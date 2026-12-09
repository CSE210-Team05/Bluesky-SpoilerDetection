# Components and processes

Each major capability sits behind a public interface module, with its
implementation in a private `*_core` directory below it. Other components use
the interface, never the core or the database directly. This keeps storage
and transport details replaceable without touching their consumers.

## Summary

| Component | Responsibility | Durable state |
| --- | --- | --- |
| Coordinator | Starts, supervises, and stops the complete process group | None, apart from the supervision status file |
| Bluesky interface | Filters Jetstream events, checkpoints the cursor, and owns the post queue | Post queue shards |
| Spoiler interface | Claims posts and durably hands positive results to the label queue | Label queue shards |
| Detector | Pure classification plus a thin worker loop | None |
| Publisher | Publishes CID-scoped labels and acknowledges successes | Publication history in the label shards |
| Metrics gateway | Samples aggregate queue state and serves the local dashboard | In-memory snapshot |

## Process tree

Everything runs as child processes of one coordinator. The numbers of
detectors and publishers come from `detectors.workers` and
`publishers.workers`.

```mermaid
flowchart TB
    C[coordinator.py]
    C -->|1. start, wait for /health| G[metrics.gateway<br/>critical, not restarted]
    C -->|2. start| D[detector-1 ... detector-N<br/>restarted on exit]
    C -->|3. start| P[publisher-1 ... publisher-M<br/>restarted on exit,<br/>halted as a group on 78 or 79]
    C -->|4. start| R[reader<br/>stops the pipeline on error]
    D --- PS[(Post shard i mod post_shards)]
    D --- LS[(Every label shard)]
    P --- LP[(Label shard i mod label_shards)]
    R --- AP[(Every post shard)]
```

## Coordinator

`coordinator.py` is the only command an operator runs. It:

1. Loads `config/pipeline.json` (or the file given with `--config`) and
   validates it, including the detector rule file and, in live mode, the
   publisher settings and credentials. Invalid configuration stops startup
   before anything else happens.
2. Takes an exclusive lock on each queue's base path, so a second coordinator
   on the same queues fails instead of competing. The locks are held until
   shutdown and need Linux or macOS.
3. Rectifies both queues to the configured shard counts (see
   [Sharding and storage](storage.md)).
4. Starts the metrics gateway and waits until it reports ready, then starts
   the detector workers, the publisher workers, and finally the reader.
   Starting consumers before the reader means accepted posts always have
   someone to process them.
5. Supervises the children until it is asked to stop or the work is done.

**Supervision rules.** A detector or publisher that exits is restarted after
`supervision.restart_delay_seconds`, up to `supervision.max_restarts` times;
beyond that the coordinator stops everything. The gateway and the reader are
critical singletons and are never restarted: if either stops unexpectedly the
whole pipeline stops, rather than risking two owners of the dashboard port or
the stream cursor. A publisher halt (exit code 78 or 79) is handled
separately; see [Failure handling](failure-handling.md).

**Shutdown.** `Ctrl-C` or `SIGTERM` stops every child together, waiting up to
`supervision.shutdown_timeout_seconds` before killing stragglers. With a
finite input (a replay file, or `--max-events` on the live stream), the
coordinator waits for the reader to finish and both queues to drain, then
shuts down by itself.

The coordinator writes publisher supervision state to
`supervision.status_file` so the dashboard can show when publishing has
stopped.

## Reader

`Bluesky_interface/post_fetcher_core/post_fetcher.py` runs as one process. It
connects to the Jetstream endpoints listed in `reader.endpoints` and asks
only for `app.bsky.feed.post` events. A JSON Lines file can replace the live
stream for development (`--input`).

The reader keeps only `create` operations for posts and ignores updates,
deletes, and everything else. For each accepted post it builds a `PostJob` and
saves it to the post queue in the same transaction that advances its stored
cursor, so it can never checkpoint past a post it did not save. With
`reader.author_dids` set, it also drops posts from other authors; those events
still advance the cursor.

The reader stays deliberately small: read, filter, save, continue. It never
classifies. On disconnect it reconnects from the last committed cursor with
bounded exponential backoff, rotating through the configured endpoints. If an
open connection delivers no events for `reader.idle_timeout_seconds`, the
reader treats it as stalled and reconnects to the next endpoint, which turns a
silent upstream stall into a visible reconnect.

## Bluesky interface (post queue owner)

`Bluesky_interface/post_fetcher_interface.py` is the boundary between fetched
Bluesky data and the rest of the system. It owns the post queue: its schema,
migrations, sharding, cursor, stream health, and all queue operations. The
post queue is a work queue: each post job goes to exactly one detector, and
jobs stay until acknowledged, so detectors can be restarted or scaled without
losing accepted posts.

## Spoiler interface and detector workers

`spoiler_interface/spoiler_interface.py` is the only public boundary for
detection and its results. It is a library used inside every detector worker,
not a separate service. Each worker gets its own adapter, which:

- claims post jobs and presents them to classification code as plain
  `SpoilerItem` values, hiding leases and transactions;
- writes positive results to the label queue on a background thread, through a
  bounded buffer, so classification continues while the database write
  happens;
- acknowledges or retries each source post after its result is written.

A full buffer makes the worker wait rather than grow memory or hold leases
indefinitely. The same module owns the label queue's schema, sharding, and
recent-spoiler history.

`spoiler_interface/spoiler_core/spoiler_detector.py` holds the classification
logic, `isSpoiler(item, detector) -> (id, bool)`, and the thin worker loop. It
has no queue, transaction, or retry responsibilities. `spoiler_interface/rules.py`
parses and validates the rule file for both the coordinator and the detectors.
See [Detection rules](detection.md).

The word *detector* is used for classification to keep it distinct from the
*labeler*, the AT Protocol service (Ozone) that publishes labels.

## Publisher workers

`label_publisher/publisher.py` runs as a pool of worker processes. Each one
claims label jobs from its assigned label shard and publishes them through a
`LabelClient`:

- `DryRunLabelClient`, the default, prints the label and succeeds without
  contacting any service.
- The live client in `label_publisher/ozone_client.py` sends the label to
  Ozone through the moderator account's PDS. See
  [How labeling works](../ozone/ozone-system-overview.md).

In `controlled` mode the publisher checks each job's author against
`publishers.author_dids` before publishing and skips other authors, which also
protects jobs that were queued earlier or replayed. The publisher acknowledges
a job only after the client succeeds. Clients report failures as classes from
`label_publisher/errors.py`, and the publisher maps each class to a queue
operation; see [Failure handling](failure-handling.md).

## Metrics gateway and dashboard

`metrics/gateway.py` runs as a coordinator-managed process that serves both
the dashboard page (from `docs/`) and the `/metrics` JSON on one loopback
address. It refuses non-loopback addresses. `metrics/snapshot.py` builds the
read-only snapshot. See [Metrics and dashboard](observability.md).
