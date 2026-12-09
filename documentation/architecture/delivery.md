# Delivery guarantees

The pipeline promises that an accepted post that matches a spoiler tag ends
up with exactly one logical label, even across crashes, restarts, and service
outages. It keeps that promise with three ideas: durable queues between
stages, at-least-once delivery, and deterministic job IDs that make repeats
harmless.

## Durable queues

There are two queues, each a set of SQLite databases owned by one interface:

| Queue | Owner | Holds | Consumed by |
| --- | --- | --- | --- |
| Post queue | `Bluesky_interface` | Every accepted post (`PostJob`) | Detector workers |
| Label queue | `spoiler_interface` | Only posts classified as spoilers (`LabelJob`) | Publisher workers |

A job stays in its queue until a worker acknowledges it, so a crashed worker
loses nothing: its jobs become available again. The queues also absorb
differences in speed. If publishing is rate limited or stopped, positive
results wait in the label queue while reading and detection continue.

## Deterministic job IDs

Every job's ID is a SHA-256 hash of the inputs that identify it:

- A **post job** is identified by its position in the stream: stream ID,
  sequence, and operation index.
- A **label job** is identified by the post's AT URI, CID, and label value.

Inserting a job whose ID already exists does nothing, so redelivering the same
work cannot create a second logical job. The label job ID also travels to
Ozone as the label event's `externalId`, which lets Ozone recognize a resent
event (see [Idempotent publication](#idempotent-publication)).

## The positive handoff

A detector cannot commit to both queues in one transaction, because they are
separate databases with separate owners. So a positive result is handed off
in a fixed order:

1. Insert the deterministic label job into the label queue.
2. After that insert commits, acknowledge the source post job.

If the detector dies between the two steps, the post job is delivered again,
detected again, and its label job insert is ignored because the ID already
exists. The order must never be reversed: acknowledging first and then
crashing would lose the label. A negative result needs only step 2.

## Leases and stale workers

A worker claims jobs for a limited time, a **lease**. If the worker does not
finish before the lease expires, the job can be claimed again by any worker.
This is how work held by a crashed or stuck worker is recovered without
anyone noticing the crash.

Leases create a hazard: a slow worker may try to finish a job after its lease
expired and another worker has claimed it. Both queues refuse that:

- **Post jobs.** Acknowledgement and retry must supply the `attempt_count`
  captured when the job was claimed, and the lease must still be valid. Every
  claim increments the count, so an older attempt cannot complete a newer
  one, even under the same worker ID.
- **Label jobs.** Every claim gets a fresh **claim token**. Acknowledgement,
  retry, and dead-lettering require that token and a valid lease. The token is
  separate from the attempt count because some label retries refund the
  attempt; a refunded count could otherwise match an older claim.

## Retries and dead letters

A failed job goes back to the queue with a delay. After too many attempts it
becomes **dead**: it stays in the database for inspection and counting but is
never claimed again.

- **Detection.** A detector retries a failed post after 5 seconds and marks it
  dead on its fifth attempt. These values are fixed in the detector worker.
- **Publication.** The publisher distinguishes failures that belong to one job
  from failures that belong to the publisher or the service. Transient
  errors back off exponentially and dead-letter at `publishers.max_attempts`;
  permanent rejections are dead-lettered immediately; rate limits and
  publisher halts release jobs without spending an attempt. The full table is
  in [Failure handling](failure-handling.md).

There is no supported way yet to list or requeue dead jobs; see
[Decisions and open questions](decisions.md).

## Idempotent publication

The publisher acknowledges a label job only after the labeling client
succeeds. A crash or timeout after Ozone accepted the label, but before the
acknowledgement, means the job is delivered again. That is safe because:

- The label job ID is sent as `externalId`. Ozone answers a repeat for the same
  subject with `DuplicateExternalId`, which the publisher treats as success.
- After acknowledgement, the job ID is recorded in the label queue's
  published-label history. The label queue refuses to enqueue a job whose ID
  is in that history, so detecting the same post version again does not send
  a new label.
- Live mode keeps each claimed batch's worst-case publication time inside the
  lease, which reduces the chance of two workers sending the same job at once.
  It reduces overlap; the `externalId` check is what makes overlap harmless.

Labels carry both the post AT URI and CID, so a label applies to the exact
version that was classified. An edited post has a new CID and is not
reprocessed; deleted posts need no action.

## Recent spoiler history

When a label job is acknowledged, the label queue also stores the post's text
in a bounded history: the 50 most recently acknowledged spoilers per shard.
The sharded interface merges these and returns the newest 50 overall through
`recent_spoilers()`, which feeds the dashboard's **Stats for Nerds** tab.
Trimming this history never removes published-label records used for
idempotency.
