# Decisions and open questions

The original architecture document ended with a list of decisions still to be
made. This page records how each one was resolved in the code, and which
remain open. Open items are also tracked, with limitations and verification
gaps, on the [roadmap](../roadmap.md).

## Decided

**Job schemas.**
:   A post job (`PostJob` in `Bluesky_interface/post_fetcher_interface.py`)
    carries the stream ID, sequence, operation index, post URI, CID, author
    DID, text, `createdAt`, and the reader's intake time. A label job
    (`LabelJob` in `spoiler_interface/spoiler_interface.py`) carries the post
    URI, CID, label value, detection time, detector version, the post's
    original intake time (`pipeline_started_at`), and the post text. Both IDs are deterministic; see
    [Delivery guarantees](delivery.md#deterministic-job-ids).

**Cursor storage.**
:   The stream cursor is stored in the post queue, in the same transaction as
    the posts it covers. See [Sharding and storage](storage.md).

**Detection retries.**
:   A failed classification is retried after 5 seconds, and the post job
    becomes dead on its fifth attempt. Both values are fixed in the detector
    worker and cannot be changed from `config/pipeline.json`.

**Publication retries.**
:   Publication failures are classified and handled as described in
    [Failure handling](failure-handling.md#publication-failures).

**Label corrections.**
:   Incorrect labels are corrected by an authorized moderator in the Ozone web
    interface, which records a negation. The pipeline has no correction
    command. See the [operator runbook](../ozone/ozone-operator-runbook.md#6-correct-a-label).

## Still open

**Reader failover.**
:   Exactly one reader runs, and queue locks stop a second coordinator from
    sharing the queues. There is no standby reader or leader election, so if
    the machine stops, ingestion stops until it restarts.

**Dead jobs.**
:   Dead jobs are counted and kept, but there is no supported way to list,
    inspect, or requeue them.

**When to replace SQLite.**
:   No measured queue-depth, lock-wait, or write-latency threshold has been set
    that would trigger moving to an external queue broker.

**Correction tooling.**
:   A correction command and better handling of contextual false positives are
    tracked in [issue #22](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/22).
