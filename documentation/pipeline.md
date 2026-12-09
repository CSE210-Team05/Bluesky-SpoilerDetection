# Pipeline

## Supported input

Both the live Jetstream reader and JSON Lines replay accept only new
`app.bsky.feed.post` records from commit events with a `create` operation.
The reader places the post's `record.text` in the durable post queue; detector
workers classify that text.

Updates, deletes, and events for other collections do not become detector
jobs. Image contents are outside this processing path: a post with an image
is classified using its record text only.

## Classification rule

The keyword detector matches configured tags literally and case-insensitively
against the post's record text. Whole-word matching requires that a tag is not
immediately preceded or followed by a word character: a Unicode letter or
number, or an underscore. Punctuation within a configured tag is literal.

A match for any eligible tag produces a positive decision and enters the
durable label handoff described below. With no matching tag, the decision is
negative: the source post job is acknowledged without creating a label job.

Unscheduled tags are always eligible. A scheduled rule is eligible when its UTC
start is at or before the post's stored intake timestamp and that timestamp is
strictly before its end. Workers check this for every item using the rules
loaded at startup, so newly received posts reflect transitions automatically.
`SpoilerWorkerInterface` copies `PostJob.received_at` into
`SpoilerItem.evaluation_time`, and `isSpoiler()` forwards it to the detector.
Legacy unscheduled inputs may omit the timestamp; a detector with schedules
requires a finite integer or float, including when an unscheduled tag matches.
Missing times, booleans, non-numeric values, and non-finite floats are rejected.

Queued and retried posts retain their original intake context through expired
leases, restarts, and shard rectification. Fresh replay uses replay intake time;
events at or below the saved cursor create no new work. This uses the existing
timestamp schema without a database migration. The public
`spoiler_interface.rules.load_rules()` parser validates and normalizes the saved
configuration before coordinator queue preparation and worker startup.

Keep the saved rule file across restarts and unchanged while draining work
whose results must remain reproducible. Editing it requires stopping and
restarting the coordinator. Window transitions use the loaded rules and require
no restart. See [scheduled configuration](operations.md#scheduled-rule-configuration)
and [intake-time examples](operations.md#scheduled-evaluation-time).

Overlapping eligible rules combine ordinary keyword matches into one decision.
All matches use the file's label value and the existing identity formed by post
URI, CID, and label value. Publisher retries use the durable label job without
reevaluating schedules. Window expiry does not retract already published labels.

Keyword matching is the MVP's classification rule. A positive decision records
a keyword match; it does not establish whether the text reveals a story
outcome.

### Examples and contextual limitations

With `tags` set to `["spoiler"]`, these synthetic record texts produce the
following decisions:

| Record text | Decision | Reason |
| --- | --- | --- |
| `SPOILER! An invented character wins.` | Positive | Case-insensitive whole-word match. |
| `I enjoyed the soundtrack.` | Negative | No configured tag. |
| `This spoilerish word is harmless.` | Negative | The tag is embedded in a larger word. |
| `This is a spoiler-free review.` | Positive | The hyphen permits a whole-word match despite the spoiler-free context. |
| `The rear spoiler improves the car's aerodynamics.` | Positive | The automotive use still matches the tag. |
| `The imaginary hero is secretly the villain.` | Negative | A story reveal without a configured tag is missed. |

The keyword MVP does not interpret context or negation. Spoiler-free reviews
and automotive discussions can therefore receive positive decisions even
without revealing a story outcome. It can also miss reveals that contain no
configured tag. Contextual false positives and label correction belong to
[issue #22](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/22).

## Component ownership

| Component | Responsibility | Durable state |
| --- | --- | --- |
| Coordinator | Starts, supervises, and stops the complete process group | None |
| Bluesky interface | Filters Jetstream events, checkpoints cursors, and owns post queues | Post SQLite shards |
| Spoiler interface | Claims posts and durably hands positive results to label queues | Label SQLite shards |
| Detector | Pure classification plus a thin worker loop | None |
| Publisher | Publishes CID-scoped labels and acknowledges successes | Publication history in label shards |
| Metrics gateway | Samples aggregate queue state and serves the local dashboard | In-memory snapshot |

The interface modules own their schemas. Other components use those interfaces
instead of issuing SQL against their databases.

The dashboard reads top-level tags, label value, and detector version from the
file selected by `metrics.tag_config`. It does not display scheduled windows
or confirm a worker's loaded rules or a queued post's eligibility. See
[configuration visibility](operations.md#spoiler-tags) before using the display
to interpret a classification.

## Delivery semantics

Queue delivery is at least once. Jobs have deterministic identifiers so a
crash after a downstream write but before an upstream acknowledgement cannot
create a second logical job.

For a positive detection the handoff order is:

1. Insert the deterministic label job.
2. Commit the label transaction.
3. Acknowledge the leased post job.

Reversing steps 1 and 3 could lose a label. Repeating them is safe because the
label queue has a uniqueness constraint over the label identity.

For publication, the publisher acknowledges a label job only after the
labeling client succeeds. The live Ozone client sends the label job ID as
`externalId`; if a response is lost and the job is redelivered, Ozone reports
`DuplicateExternalId`, which is acknowledged as already published. Failures
that belong to the service or the publisher, such as rate limits and
credential errors, release jobs without consuming their retry budget. See
[Operations](operations.md#live-label-publishing) for the full failure table.

## Sharding

`databases.post_shards` and `databases.label_shards` define the authoritative
local queue layout. At coordinator startup, rectification creates a complete
new generation, redistributes active work by stable job ID, and switches the
manifest only after every destination shard commits. Each shard must have at
least one corresponding worker.

SQLite databases must be on a local disk. WAL mode, short transactions,
claimable-job indexes, and bounded worker buffers reduce contention, but the
throughput gate should be consulted before raising production demand.
