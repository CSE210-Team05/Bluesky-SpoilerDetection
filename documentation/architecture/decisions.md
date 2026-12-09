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

## Scheduled detection rules

The design for scheduled rules
([issue #31](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/31))
is recorded in
[`DESIGN.md`](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/blob/main/DESIGN.md)
at the repository root, which also lists the eight implementation steps, all
marked done. Its main decisions:

**Schedules control eligibility, nothing else.**
:   A scheduled rule decides whether its keywords are checked for a post. It
    does not expire or retract labels already published, and it does not
    change label identity (post URI, CID, and label value).

**Half-open windows in UTC.**
:   Times must carry a timezone and are normalized to UTC. A rule is eligible
    when `start <= evaluation_time < end`, so the start is included and the
    end is not. Invalid windows are rejected at startup.

**Intake time is the evaluation time.**
:   One policy covers live, queued, retried, and replayed posts: use the
    `received_at` timestamp stored when the post was first accepted, never
    the processing time, the post's `createdAt`, or Jetstream's `time_us`. A
    retry that crosses a window boundary therefore cannot change the
    decision.

**No clock in classification.**
:   The detector receives the evaluation time as an argument and never reads
    the current time, which keeps it pure and makes boundaries testable with
    a controlled clock.

**Automatic transitions, manual edits.**
:   Workers load the rule file once and check windows for each post, so a
    window opening or closing needs no restart. Editing the file still uses
    the existing stop, edit, restart procedure.

**Compatibility.**
:   Existing unscheduled tag files keep working unchanged. The feature reuses
    the existing `received_at` column and the existing rectification path,
    so it needed no database migration. The queue guarantees, including the
    positive handoff order, are unchanged.

**Evidence without a new gate.**
:   Throughput with a scheduled rule is measured in CI as supplementary
    evidence and does not change the required throughput gate; see
    [Quality gates](../quality-gates.md#supplementary-scheduled-measurement)
    and [Scheduled rule evidence](../scheduled-rules-evidence.md).

How the rules behave is described in
[Detection rules](detection.md#scheduled-rules).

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
