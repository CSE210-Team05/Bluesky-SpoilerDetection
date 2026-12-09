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

The coordinator locks each configured queue base path before rectification and
holds those advisory locks until shutdown. A second coordinator sharing either
queue fails startup. Lock files are persistent: do not delete them while any
coordinator could be running, even if they appear empty. Older pipeline
versions and workers started directly do not participate in this protection;
stop them before starting a coordinator. Locking currently supports Linux and
macOS; other operating systems fail startup.

### Spoiler tags

The default detector rules are in `config/spoiler_tags.json`. The file lists
common spoiler words and phrases, such as `spoiler alert`, `plot twist`,
`dies`, `killed`, and `season finale`. A shortened version:

```json
{
  "tags": ["spoiler", "spoilers ahead", "spoiler alert", "plot twist", "dies", "killed"],
  "label_value": "spoiler",
  "version": "keyword-v2"
}
```

The list is broad on purpose. Words like `died` and `killed` also match posts
that are not about media, so expect some false positives.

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
## Live label publishing

For access, a safe one-post replay, verification, and correction, see the
[Ozone operator runbook](ozone/ozone-operator-runbook.md).

A controlled real-service test is recorded in [Ozone publication evidence](ozone/ozone-publication-evidence.md).

To verify automatic labeling from live Jetstream with controlled posts, use
the [controlled live pipeline test](deployment/deployment-live-test.md) and
record the observations described there.

Publishers default to `publishers.mode: "dry-run"`: they print and acknowledge
simulated labels without contacting Bluesky. `"controlled"` publishes only for
approved authors; `"unrestricted"` deliberately permits live publication for
any author. The hosted labeler is described in [MVP spoiler label](spoiler-label.md).

### How a label is published

Each publisher logs in to the **authorized moderator account's own PDS** with
`com.atproto.server.createSession` and sends
`tools.ozone.moderation.emitEvent` to that PDS with the header
`atproto-proxy: <labeler_did>#atproto_labeler`, so the PDS forwards the call
to Ozone with a service-auth token ([XRPC service proxying](https://atproto.com/specs/xrpc)).
The account must be an Ozone team member with the **moderator** role;
Ozone rejects label events from triage members. The event is a
`modEventLabel` with `createLabelVals: ["spoiler"]` on a
`com.atproto.repo.strongRef` subject (post URI and CID), and `externalId`
is the deterministic label job ID.

### Configuration

Add a `live` block and select `"controlled"` or `"unrestricted"`. Only
non-secret values belong in this file:

```json
"publishers": {
  "workers": 1,
  "mode": "controlled",
  "author_dids": ["did:plc:<approved-test-account>"],
  "lease_seconds": 60,
  "max_attempts": 8,
  "retry_base_seconds": 5,
  "retry_max_seconds": 300,
  "live": {
    "pds_url": "https://<moderator-account-pds>",
    "labeler_did": "did:plc:<ozone-service-did>",
    "service_id": "atproto_labeler",
    "request_timeout_seconds": 10,
    "batch_size": 1,
    "max_workers": 1,
    "login_min_interval_seconds": 60,
    "mod_tool_name": "bluesky-spoiler-detection"
  }
}
```

Credentials come only from the environment of the coordinator process and
are inherited by publishers. Never put them in configuration files, command
lines, or logs. Use an [app password](https://atproto.com/specs/xrpc), not
the account password:

| Variable | Value |
| --- | --- |
| `SPOILER_LABELER_IDENTIFIER` | Handle or DID of the authorized moderator account |
| `SPOILER_LABELER_APP_PASSWORD` | App password of that account |

Before starting any process, the coordinator rejects:

- a missing `live` block, a placeholder or non-`did:plc`/`did:web` labeler DID,
  or a PDS URL that is not an HTTPS origin without credentials, a path, query,
  or fragment;
- a label value in `config/spoiler_tags.json` that does not match `^[a-z-]+$`
  or exceeds 128 bytes;
- more publishers than `live.max_workers` (default 1). Every publisher logs in
  separately and `createSession` is rate-limited per account, so live mode
  uses a small pool. Because each label shard needs a publisher, also lower
  `databases.label_shards`; startup rectification moves the backlog;
- `live.batch_size` x worst-case publish time not shorter than
  `lease_seconds`. One publish can take up to four requests (emit, refresh,
  re-login, resend), each bounded by `request_timeout_seconds`. With the
  defaults, 1 x 4 x 10 s = 40 s fits a 60 s lease;
- missing credential variables (only their names are printed).

### Labeling scope

`publishers.mode` is `dry-run` by default. Select `controlled` with a
non-empty `publishers.author_dids` array of approved `did:plc` or `did:web`
authors, or select `unrestricted` explicitly to label matching posts from any
author. Controlled mode validates the post AT URI and CID shape and checks its author at the
publisher, including for jobs already queued or created by replay. Missing or
malformed identities are skipped. Invalid, empty, missing, or conflicting
settings fail startup; old `dry_run: false` and `allow_public_labeling` settings
must be replaced with an explicit mode. Existing `dry_run: true` remains safe
when no mode is specified. Do not combine the old and new settings.

A skip removes the claimed job without a publication acknowledgement, a
published-label record, recent spoiler history, or publish/traversal metrics.
The worker logs aggregate `controlled_skipped` counts per batch; these counts
are not persisted. A later replay may enqueue the same job again, and can
publish it if the author is then approved. Queue depth counts active jobs;
therefore skipped jobs do not leave a phantom backlog. This read performs a
row count, a simple tradeoff that may cost more on very large queues.

`reader.author_dids` remains an independent optional ingestion filter. Omit it
to ingest and classify posts from all authors in controlled mode. When set,
the reader drops other authors before queueing. It batches checkpoints for
discarded events at roughly half-second intervals while events arrive, and
flushes on clean shutdown or reconnect. An accepted post and its cursor are
still committed together immediately. A crash can replay discarded events
since the last checkpoint, and stream event totals can temporarily lag.
This filter also applies to replay. The reader filters locally: it does not
send Jetstream's `wantedDids` parameter, which the
[Jetstream (legacy) documentation](https://github.com/bluesky-social/jetstream-legacy#consuming-jetstream)
describes for `/subscribe` with up to 10,000 DIDs. Jetstream therefore still
sends the reader the public post stream.

### Failure handling

The HTTP client does not follow redirects, so it never forwards a session
credential to a redirected URL. Configure the account's actual HTTPS PDS origin;
redirect responses are handled as failures rather than followed.

Errors are matched by the XRPC `error` name first and the HTTP status second;
message text is never used for classification.

| Response | Queue effect |
| --- | --- |
| 2xx | Acknowledge |
| 3xx redirect | Publisher halt, exit code 78; do not follow the redirect |
| `DuplicateExternalId` | Already published by an earlier attempt whose response was lost: acknowledge |
| `ExpiredToken` | Refresh the session once and resend |
| 429 | Defer the batch after `Retry-After` (capped at `retry_max_seconds`) **without** spending attempts; the worker pauses |
| Timeout, connection error, 500/502/503/504 | Retry with exponential backoff from `retry_base_seconds` to `retry_max_seconds`; dead-letter after `max_attempts` |
| `SubjectHasAction`, 501, other 4xx | Dead-letter immediately; the reason is stored in `last_error` |
| 401, 403, 404, rejected login | Publisher halt, exit code 78 |
| 429 on `createSession` | Publisher halt, exit code 79 |

A halted publisher releases its claimed jobs without spending attempts. The
coordinator stops **only** the publisher group and does not restart it, so a
credential problem cannot loop logins. The reader and detectors keep running
and positive results accumulate durably in the label queue. The dashboard
shows a **Label publishing is stopped** banner with the component, exit code,
and reason, and the publisher's stderr contains the redacted service error.
Fix the configuration, then restart the coordinator to resume publishing the
backlog. A finite replay in this state exits with the halt code once detection
has drained.

Logins are additionally spaced by `live.login_min_interval_seconds`: if a
session must be re-established sooner, the job is retried after the interval
instead of calling `createSession` again.

### Correct an incorrect label in Ozone

An authorized moderator can remove a label through the Ozone web interface:

1. Sign in to the Ozone service and find the affected post by its Bluesky URL
   or AT URI. Confirm the subject and its currently applied label.
2. Open **Take Action**, choose **Label**, and deselect the active `spoiler`
   chip so it is no longer highlighted. Add a reason for the action if useful.
3. Submit the action and confirm the moderation history reports `spoiler` as
   removed. The action affects only the selected subject.
4. Verify the service's `com.atproto.label.queryLabels` response for that post
   and labeler DID. The tested Ozone service returned a `spoiler` record with
   `neg: true`; a returned label record is therefore not necessarily active.
5. Check the post from a subscribed Bluesky account with a warning preference.
   Refresh or reopen the feed and allow time for the correction to propagate.

The controlled correction and its observed subscriber result are recorded in
[Ozone publication evidence](ozone/ozone-publication-evidence.md). This is an Ozone
UI workflow; the publisher does not provide a correction command. Label
removal does not erase the pipeline's published-job idempotency history.

### Idempotency

The label job ID is `sha256(post URI, CID, label value)`. It routes the job to
its shard, deduplicates the label queue, is recorded in published-label
history after acknowledgement, and is sent as Ozone's `externalId`. Ozone
rejects a second label event with the same `externalId` for the same subject
with `DuplicateExternalId`, which the publisher treats as success.

Ozone stores labels with an upsert on `(src, uri, cid, val)`. If an identical
label is ever re-emitted (for example through the Ozone UI, or by a racing
request that bypassed the `externalId` check), there is still a single label,
but it receives a **new id, `cts` timestamp, and signature** and is
re-broadcast to subscribers. This behaviour comes from Ozone's implementation
rather than a protocol guarantee; see the
[label specification](https://atproto.com/specs/label) for how `cts`
resolves conflicting labels.

The publisher defers a claimed job when its configured worst-case publication
budget would outlive the lease. This reduces overlapping sends but does not
replace service-side idempotency. Each claim also has a fresh token. The queue
rejects acknowledgement, retry, and dead-letter operations from an expired or
replaced claim, including a replacement using the same worker ID. A token is
independent of the attempt count, because some retries refund that count.

The claim-token column is added automatically to existing label databases.
Before upgrading, stop the coordinator and all older workers; do not mix old
and new worker code against the same queue. Existing leased jobs without a
token remain leased until they expire, or are reset to pending during shard
rectification. The next claim gets a fresh token. Read-only metrics adapters do
not perform this migration. Do not delete queue databases to perform an upgrade.
