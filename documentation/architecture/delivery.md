# Delivery guarantees

The pipeline promises that an accepted post that matches a spoiler tag ends
up with exactly one logical label, even across crashes, restarts, and service
outages. It keeps that promise with three ideas: durable queues between
stages, at-least-once delivery, and deterministic job IDs that make repeats
harmless.

## One post, end to end

This is the path of a post that matches a spoiler tag, in live mode, split
into its two halves. Every arrow into a queue is a committed SQLite
transaction.

**Intake and detection**

```mermaid
sequenceDiagram
    participant J as Jetstream
    participant R as Reader
    participant PQ as Post queue
    participant D as Detector
    participant LQ as Label queue
    J->>R: 1. post event
    R->>PQ: 2. job + cursor
    D->>PQ: 3. claim
    Note over D: 4. positive
    D->>LQ: 5. label job
    D->>PQ: 6. acknowledge
```

**Publication**

```mermaid
sequenceDiagram
    participant LQ as Label queue
    participant P as Publisher
    participant O as Ozone
    P->>LQ: 7. claim
    P->>O: 8. emitEvent
    O-->>P: 9. success
    P->>LQ: 10. acknowledge
```

1. Jetstream sends a post-create event to the reader.
2. The reader inserts the post job and advances its cursor in one
   transaction.
3. A detector claims the job, receiving a lease and the attempt count.
4. The detector classifies the text as positive.
5. It inserts the label job. If a job with the same ID exists, the insert is
   ignored.
6. Only then does it acknowledge the post job, which deletes it.
7. A publisher claims the label job, receiving a lease and a claim token.
8. It sends Ozone an `emitEvent` request with the label job ID as
   `externalId`.
9. Ozone answers with success, or with `DuplicateExternalId` if it already
   has that event; both count as success.
10. The publisher acknowledges the label job, which records it as published
    and deletes it.

A negative post stops after classification: the detector acknowledges the
post job and writes nothing to the label queue. In dry-run mode the publisher
prints the label instead of calling Ozone and then acknowledges it.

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

## Job states

Both queues store each job with one of three states: `pending`, `leased`, or
`dead`. Finished jobs are not marked done; they are deleted.

```mermaid
flowchart TB
    NEW([Inserted]) --> PEND[pending]
    PEND --> CLAIM{{claim: attempt count + 1}}
    CLAIM --> LEASED[leased]
    LEASED -->|lease expires| EXP[leased, lease expired]
    EXP --> CLAIM
    LEASED -->|acknowledge| DONE([Deleted])
    LEASED -->|retry, attempts left| PEND
    LEASED -->|retry, no attempts left| DEAD[dead]
```

The diagram shows the transitions both queues share; the label queue adds
three more, listed below. The details:

- **Pending** jobs become claimable at their `available_at` time, which a
  retry sets in the future to create the backoff delay.
- **Claiming** increments the attempt count. A label claim also issues a new
  claim token. Jobs are claimed in stream order for posts and in detection
  order for labels.
- An **expired lease** leaves the row marked `leased`, but the claim query
  treats it as claimable, so another worker (or the same one) can take it.
  The old worker's acknowledgement is then refused.
- **Acknowledging** a post job deletes it. Acknowledging a label job deletes
  it and records the job ID in the published-label history and the post in
  the recent-spoiler history, in the same transaction.
- **Retrying** returns the job to `pending` after a delay, or makes it `dead`
  if its attempt count has reached the limit (5 for detection,
  `publishers.max_attempts` for publication).
- **Label-only operations.** `dead_letter` makes a label job dead
  immediately. A release with `count_attempt=False` refunds the attempt the
  claim spent, so rate limits and publisher halts never push a job toward
  `dead`. `skip` deletes a job whose author is not approved in `controlled`
  mode, without recording it as published.
- **Rectification** at startup turns every `leased` job back into `pending`,
  because the workers holding those leases are gone.
- **Dead** jobs are never claimed again.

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

In dry-run mode the client only prints the label, so an acknowledgement
records a simulation, not a publication. It is still written to the
published-label history, so if the same queues are later used in a live
mode, those post versions are not labeled again.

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
