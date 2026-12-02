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

## Live label publishing

Publishers run in dry-run mode by default (`publishers.dry_run: true`): they
print each label and acknowledge it without contacting Bluesky. Setting
`dry_run` to `false` publishes through an [Ozone](https://atproto.com/guides/using-ozone)
labeler. The hosted labeler itself (account, service DID, signing key,
`spoiler` definition) is described in [MVP spoiler label](spoiler-label.md).

### How a label is published

Each publisher logs in to the **labeler bot account's PDS** with
`com.atproto.server.createSession` and sends
`tools.ozone.moderation.emitEvent` to that PDS with the header
`atproto-proxy: <labeler_did>#atproto_labeler`, so the PDS forwards the call
to Ozone with a service-auth token ([XRPC service proxying](https://atproto.com/specs/xrpc)).
The bot account must be an Ozone team member with the **moderator** role;
Ozone rejects label events from triage members. The event is a
`modEventLabel` with `createLabelVals: ["spoiler"]` on a
`com.atproto.repo.strongRef` subject (post URI and CID), and `externalId`
is the deterministic label job ID.

### Configuration

Add a `live` block under `publishers` and set `dry_run` to `false`. Only
non-secret values belong in this file:

```json
"publishers": {
  "workers": 1,
  "dry_run": false,
  "lease_seconds": 60,
  "max_attempts": 8,
  "retry_base_seconds": 5,
  "retry_max_seconds": 300,
  "live": {
    "pds_url": "https://<labeler-account-pds>",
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
| `SPOILER_LABELER_IDENTIFIER` | Handle or DID of the labeler bot account |
| `SPOILER_LABELER_APP_PASSWORD` | App password of that account |

Before starting any process, the coordinator rejects:

- a missing `live` block, a placeholder or non-`did:plc`/`did:web` labeler DID,
  or a PDS URL that is not `https://`;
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

### Failure handling

Errors are matched by the XRPC `error` name first and the HTTP status second;
message text is never used for classification.

| Response | Queue effect |
| --- | --- |
| 2xx | Acknowledge |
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

Within this pipeline the lease guard prevents that race: a publisher defers,
rather than sends, any claimed job whose worst-case publish time would
outlive its lease, because an expired lease lets another publisher claim and
send the same job.
