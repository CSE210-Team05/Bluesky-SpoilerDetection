# Operations

## Install and run

Python 3.11 or newer is required.

```shell
python -m pip install -r requirements.txt
python coordinator.py
```

The live command connects to the configured Jetstream endpoint pool. For a
finite replay, pass a JSON Lines file:

```shell
python coordinator.py --input event.jsonl
```

For a bounded live smoke test, use `--max-events`:

```shell
python coordinator.py --max-events 100
```

## Configuration

Runtime settings live in `config/pipeline.json`. The most consequential
capacity settings are the number of post and label shards, detector workers,
publisher workers, and each worker's batch and polling values.

Changing a shard count triggers startup rectification. Stop all processes and
allow the coordinator to complete this operation; do not edit shard manifests
or move individual SQLite files manually.

### Spoiler tags

The default detector rules are in `config/spoiler_tags.json`:

```json
{
  "tags": ["spoiler"],
  "label_value": "spoiler",
  "version": "keyword-v1"
}
```

| Field | Purpose | Default if omitted |
| --- | --- | --- |
| `tags` | Array of strings to match using the [classification rule](pipeline.md#classification-rule). The detector trims surrounding whitespace, drops blank tags, and removes exact duplicates while preserving order. An empty array produces no positives. | Required |
| `label_value` | Label value stored on every positive label job, independent of the matching tag. | `spoiler` |
| `version` | Detector version stored on positive label jobs. Set it explicitly to identify the configured rules. | `keyword-v1` |

To use a separate tag file, save it as `config/custom_spoiler_tags.json` and
copy `config/pipeline.json` to `pipeline-custom.json`. Retain the other settings
and change these properties in the copy:

| Pipeline property | Value |
| --- | --- |
| `detectors.tag_config` | `config/custom_spoiler_tags.json` |
| `metrics.tag_config` | `config/custom_spoiler_tags.json` (when metrics are enabled) |

Point both properties at the same file when metrics are enabled. Run from the
repository root and select the custom pipeline configuration:

```shell
python coordinator.py --config pipeline-custom.json
```

Relative tag-file paths in the pipeline configuration resolve from the
repository root, even when the pipeline file is elsewhere. Absolute tag-file
paths are also supported.

The dashboard's tags, label value, and detector version are configuration-file
values. Metrics converts tags to strings without trimming, removing blanks, or
deduplicating them. If `version` is omitted, metrics displays `unknown`, while
the detector defaults to `keyword-v1`; both default `label_value` to `spoiler`.
Detector rules are loaded once at worker startup. The gateway re-reads the
file on each snapshot refresh, normally about every 0.5 seconds, and the browser
polls once per second. A failed refresh retains the last good snapshot. Thus
the dashboard values cannot confirm the rules already loaded by a worker.

### Applying rule changes and recording configuration

Workers load rules at startup. Apply rule changes with a coordinator restart:

1. Stop the coordinator with `Ctrl-C` and wait for it and all child processes
   to exit.
2. Edit the tag file selected by `detectors.tag_config`. If metrics are enabled,
   keep `metrics.tag_config` pointing at the same file.
3. Record the selected pipeline and tag-file paths and the normalized detector
   configuration for verification: the ordered `tags` after trimming, dropping
   blanks, and removing exact duplicates, plus the effective `label_value` and
   `version`, including defaults described above. Retain this record with the
   verification results.
4. Start the coordinator again with the same pipeline configuration. For the
   custom configuration above, use
   `python coordinator.py --config pipeline-custom.json`.

Keep the tag file unchanged from recording its configuration through the end
of verification so every worker loads the same rules. Hot reload and scheduled
rule changes are separate work; a dashboard refresh does not reload workers.

## Dashboard and health

The coordinator serves the dashboard and JSON metrics from the same loopback
origin, by default at <http://127.0.0.1:8765/>. The gateway intentionally
rejects non-loopback binds. `/health` reports gateway readiness and `/metrics`
returns the last completed aggregate snapshot.

An **Up to date** stream has an active connection and a recent source cursor.
**Catching up** means events are flowing but their source timestamps lag wall
clock time. A low rate while up to date can simply mean low incoming demand.
Rising queue age or depth means a downstream stage is not keeping pace.

The dashboard separates classifier throughput from spoiler prevalence.
**Detector throughput** counts every positive and negative classification
completed per second, while **Positive labels** counts only posts matching a
configured tag. Use detector throughput—not positive-label production—to assess
processing capacity and compare it with ingestion and queue age.

Worker latency is completion-based rather than claim-based. Detector traversal
measures reader acceptance through durable classification, and publisher
traversal measures reader acceptance through publication acknowledgement. This
includes queue residence, processing, asynchronous persistence, and retries.
SQLite claim time remains separate so lock contention can be diagnosed without
mistaking it for front-to-back latency.

Use `Ctrl-C` for coordinated shutdown. A finite replay exits automatically
after the reader reaches EOF and both queues drain.


### Recent spoilers

The dashboard provides two tabs: **Performance** and **Stats for Nerds**.
The Performance tab displays pipeline metrics, while Stats for Nerds displays
a rolling list of the 50 most recently acknowledged spoiler publications,
ordered newest first.

Each entry includes the original post text, label value, and publication
timestamp. Pending, leased, and failed label jobs are not included until
publication is successfully acknowledged. Older publications without stored
post text are omitted.

The list refreshes automatically with the metrics snapshot. Recent spoiler
history persists across coordinator restarts and label shard rectification.
The history is bounded independently of the published-label records used
for publication idempotency.

Recent spoiler messages are served through the local `/metrics` endpoint.
They are not included in the static documentation site.
