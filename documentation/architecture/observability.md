# Metrics and dashboard

The coordinator runs a small HTTP gateway that serves a live dashboard and a
JSON snapshot of pipeline health. This page explains how the metrics are
collected and what they mean. For reading the dashboard while operating the
pipeline, see [Operations: dashboard and health](../operations.md#dashboard-and-health).

## How metrics are collected

There is no separate metrics service. The queues already record what
happened: each queue operation updates lifetime counters and per-minute
buckets in the same transaction as the work itself. The gateway reads those
records; workers never send metrics anywhere.

- A background sampler in the gateway refreshes an in-memory snapshot,
  normally about every 0.5 seconds. HTTP requests only return the last
  completed snapshot and never touch SQLite, so a slow refresh cannot slow
  the dashboard, and a failed refresh leaves the last good snapshot in place
  together with its age.
- The gateway opens the queues read-only (`migrate=False`). It never creates
  or changes schemas, so it cannot contend with workers for schema locks.
- Queue depth comes from constant-time counters and indexed lookups, not from
  scanning the jobs table, so observing a large backlog does not add load to
  it.
- Live rates are computed from counter changes over a short in-memory window
  (`metrics.live_rate_window_seconds`). The per-minute buckets are a coarser
  historical record.

The dashboard page in `docs/` polls `/metrics` on the same origin once per
second, with one request in flight at a time, and warns when the data is
delayed or stale.

## Why loopback only

The gateway refuses to bind to anything other than a loopback address, and
the dashboard is never published to GitHub Pages. The snapshot contains no
credentials and offers no write operations, but it is not free of user data:
the recent-spoiler history includes post text, post URI (which contains the
author's DID), and CID. To view the dashboard on the Azure VM, use an SSH
tunnel; see [VM access](../deployment/deployment-vm-access.md).

The port is bound exclusively, so a second coordinator cannot serve on the
same address.

## What the metrics mean

Several numbers look similar but answer different questions. Keep them apart:

Ingestion rate
:   Posts accepted from Jetstream per second.

Detector throughput
:   Every classification completed per second, positive or negative. This is
    the detector's capacity signal.

Positive-label rate
:   Posts matching a spoiler tag per second. This measures how common matches
    are, not how fast the detectors work.

Publish rate
:   Labels acknowledged by publishers per second.

Detector traversal
:   Time from the reader accepting a post to its classification being durably
    recorded.

Publisher traversal
:   Time from the reader accepting a post to its label being acknowledged.
    This is the full front-to-back latency of the positive path, including
    queue waits and retries. It works because the original acceptance
    timestamp travels with the label job.

DB claim time
:   Time spent waiting for the SQLite lock and running the claim query. It is
    kept separate from traversal so database contention can be diagnosed on
    its own.

Latency is measured when work is durably completed, not when it is claimed,
so it includes everything that happened in between.

## Health signals

- **Source lag** comes from Jetstream's own event timestamps, not from queue
  depth. The dashboard shows *Up to date*, *Catching up*, or *Disconnected*
  based on it. A low ingestion rate while up to date simply means few posts
  are arriving.
- **Queue depth and oldest job age** show downstream pressure. Rising values
  mean a stage is not keeping up. Empty queues mean there is no backlog; they
  do not prove the source is fresh.
- **Dead jobs** are counted per queue, and a queue row is highlighted when it
  has any.
- **Publisher halt.** The coordinator writes supervision state to
  `supervision.status_file`; the gateway exposes a whitelisted subset of it,
  and the dashboard shows a banner when publishing has stopped.

## Configuration shown on the dashboard

The dashboard shows the top-level `tags`, `label_value`, and `version` from
the file named by `metrics.tag_config`, which the gateway re-reads on each
refresh. This is the file's current content, not necessarily what the
detectors loaded at startup, and it does not include scheduled rules or
whether they are currently eligible. To reproduce a decision, use the rules
the workers loaded and the post's stored intake time; see
[Detection rules](detection.md).

## Tabs

- **Performance**: the metrics above.
- **Stats for Nerds**: up to 50 recently published spoilers, newest first,
  from the label queue's `recent_spoilers()` history. Only acknowledged
  publications appear; older entries without stored text are omitted.
