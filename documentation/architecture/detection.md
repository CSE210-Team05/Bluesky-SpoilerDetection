# Detection rules

Detection decides whether a post's text looks like a spoiler. It is a keyword
match: simple, predictable, and easy to reproduce, at the cost of context.
This page explains exactly how a decision is made.

## What is classified

Both the live Jetstream reader and JSON Lines replay accept only new
`app.bsky.feed.post` records from commit events with a `create` operation.
The reader stores the post's `record.text` in the post queue, and detectors
classify that text.

Updates, deletes, and events for other collections never become detector
jobs. Images are not examined: a post with an image is classified by its text
only.

## Where classification happens

Classification is a pure function, `isSpoiler(item, detector) -> (id, bool)`,
in `spoiler_interface/spoiler_core/spoiler_detector.py`. It has no queue,
transaction, retry, or clock responsibilities: the same input and rules
always give the same answer. Everything around it, such as claiming posts,
writing positive results to the label queue, and acknowledging the source
post, is done by the spoiler interface; see
[Components and processes](components.md#spoiler-interface-and-detector-workers).

`isSpoiler` calls `KeywordSpoilerDetector.detect`, which checks the text
against the configured tags.

## The rule file

Rules come from the tag file named by `detectors.tag_config`, by default
`config/spoiler_tags.json`. `spoiler_interface/rules.py` parses and validates
it for both the coordinator and the detector workers, so an invalid file stops
the pipeline at startup instead of failing inside a worker. The file's fields
are described in [Operations: spoiler tags](../operations.md#spoiler-tags);
rules limited to a time window are described [below](#scheduled-rules).

Each worker loads the file once, at startup, before it opens any queue.
Editing it has no effect until the coordinator is restarted.

## Keyword matching

The detector compiles one pattern per tag when it starts and matches each
tag literally and case-insensitively against the post text. A match must be a whole word: the tag may not be immediately
preceded or followed by a word character, meaning a Unicode letter or number,
or an underscore. Punctuation inside a tag is matched literally, so a tag can
be a phrase such as `example finale`.

A match for any eligible tag makes the decision positive, and the post enters
the [positive handoff](delivery.md#the-positive-handoff) to the label queue.
No match makes it negative: the post job is acknowledged and nothing is
written to the label queue.

Keyword matching is the MVP's classification rule. A positive decision means
a configured word appeared; it does not establish that the text reveals a
story outcome.

### Examples and limitations

With `tags` set to `["spoiler"]`, these synthetic texts produce the following
decisions:

| Record text | Decision | Reason |
| --- | --- | --- |
| `SPOILER! An invented character wins.` | Positive | Case-insensitive whole-word match. |
| `I enjoyed the soundtrack.` | Negative | No configured tag. |
| `This spoilerish word is harmless.` | Negative | The tag is embedded in a larger word. |
| `This is a spoiler-free review.` | Positive | A hyphen is not a word character, so `spoiler` is a whole word here despite the spoiler-free context. |
| `The rear spoiler improves the car's aerodynamics.` | Positive | The automotive use still matches the tag. |
| `The imaginary hero is secretly the villain.` | Negative | A story reveal without a configured tag is missed. |

The detector does not interpret context or negation, so spoiler-free reviews
and car discussions can be labeled, and reveals that use no configured tag
are missed. The default rules include common words such as `dies` and
`killed`, so false positives are expected. Corrections are made in Ozone; see
the [operator runbook](../ozone/ozone-operator-runbook.md#6-correct-a-label).
Better handling of contextual false positives is tracked in
[issue #22](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/22).

## Scheduled rules

A tag file can also contain **scheduled rules**: keywords that count only
during a time window. They let the team prepare tags for a release, such as
a film's title, in advance, and have them apply only while spoilers are
likely. The feature was added for
[issue #31](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/31);
its design is summarized in [Decisions and open questions](decisions.md#scheduled-detection-rules).

```json
{
  "tags": ["spoiler"],
  "label_value": "spoiler",
  "version": "keyword-v2",
  "scheduled_rules": [
    {
      "tags": ["example movie", "example finale"],
      "starts_at": "2026-12-10T18:00:00-08:00",
      "ends_at": "2026-12-24T18:00:00-08:00"
    }
  ]
}
```

Top-level `tags` are **unscheduled**: they always apply. The default
`config/spoiler_tags.json` has no scheduled rules. To match only inside
windows, keep the required top-level `tags` array but leave it empty (`[]`).

### Validation

`load_rules()` in `spoiler_interface/rules.py` validates the whole file. The
coordinator runs it before preparing any queue, including in dry-run mode,
and each detector runs it again at startup. Any error stops startup with a
message naming the rule and field, such as `scheduled_rules[0].starts_at`.

- `scheduled_rules` is optional; if present it must be an array.
- Each rule must be an object with exactly `tags`, `starts_at`, and
  `ends_at`. A missing or extra field is an error.
- `tags` must be an array of strings. Surrounding whitespace is trimmed,
  blank tags are dropped, and exact duplicates are removed, keeping the first.
  At least one tag must remain.
- `starts_at` and `ends_at` must be whole-second RFC 3339 timestamps:
  `YYYY-MM-DDTHH:MM:SS` followed by `Z` or an offset `+HH:MM` or `-HH:MM`.
  The `T` and `Z` must be uppercase. Timestamps without a timezone, with
  fractional seconds, or with a leap second (`:60`) are rejected, as are
  impossible dates and offsets.
- After conversion to UTC, both times must fall within the years 0001 to
  9999, and `ends_at` must be strictly later than `starts_at`.

### UTC normalization

The parser converts both times to UTC and stores them as whole seconds since
the Unix epoch. The example's start, `2026-12-10T18:00:00-08:00`, is the same
instant as `2026-12-11T02:00:00Z`, and its end is `2026-12-25T02:00:00Z`.
Writing a window with any offset gives the same result as writing it in UTC.

### When a rule applies

A scheduled rule is **eligible** for a post when

```text
starts_at <= evaluation_time < ends_at
```

The start is inclusive and the end is exclusive, so back-to-back windows
never overlap or leave a gap. Eligibility only allows matching: the post
still needs to contain one of the rule's tags to be positive.

Unscheduled tags are checked first, then each eligible scheduled rule in file
order. Matches are combined and duplicates removed, so overlapping rules or a
tag that appears in several places still give one decision, with the file's
`label_value`. The label's identity remains the post URI, CID, and label value;
which rule matched does not create a separate label.

### Which time is used

`evaluation_time` is the time the reader first accepted the post: the
`received_at` value stored with the post job (see
[Delivery guarantees](delivery.md)). It is not the post's `createdAt`, which
the author's client sets, and not Jetstream's `time_us`, which the reader
uses for its cursor and for source lag.

Why intake time? It is recorded by the pipeline itself, cannot be set by the
author, and is stored durably, so every attempt at classifying a post sees
the same value. That makes decisions reproducible:

- A post waiting in the queue, retried, reclaimed after an expired lease,
  or moved by shard rectification keeps its first `received_at`. A post
  accepted inside a window is still eligible if it is processed after the
  window ends; a post accepted just before the start is not eligible even if
  it is processed later.
- Inserting a job that already exists keeps the stored timestamp.
- JSON Lines replay works the same way: an event accepted for the first time
  uses its replay intake time. Replaying events the reader has already
  processed creates no new work, because the cursor check skips them.
- Classification never reads the clock. `SpoilerWorkerInterface` copies
  `received_at` into `SpoilerItem.evaluation_time`, and `isSpoiler()` passes
  it to `KeywordSpoilerDetector.detect()`.

A detector that has scheduled rules requires a finite integer or float
evaluation time, even when the text matches an unscheduled tag. Missing
times, booleans, non-numbers, and infinities raise an error, which the worker
treats as a failed attempt. A detector without scheduled rules accepts the
argument and ignores it, so `SpoilerItem(id, text)` still works.

Worked examples for the window above are in
[Operations: scheduled evaluation time](../operations.md#scheduled-evaluation-time).

### Restarts and edits

Workers load the rules once and evaluate the windows for every post, so a
window opening or closing takes effect automatically without a restart.
Editing the file still requires stopping the coordinator, editing, and
starting again; see
[Operations: applying rule changes](../operations.md#applying-rule-changes-and-recording-configuration).
Keep the file unchanged while draining work whose decisions must be
reproducible: a preserved timestamp does not preserve a decision if the rules
change.

The feature reuses the existing `received_at` column. It needed no database
migration.

### What schedules do not do

- **They never retract labels.** When a window ends, labels already published
  stay in place. Removing one is a manual correction in Ozone.
- **Publishing does not re-check them.** A label job is created once, at
  detection. Publisher retries resend that job without classifying again, so
  a window that closes while a label is waiting to be published does not
  cancel it.
- **The dashboard does not show them.** It displays only the top-level tags
  from the file named by `metrics.tag_config`, not scheduled windows or
  whether they are currently eligible.

Test and benchmark results for this feature are in
[Scheduled rule evidence](../scheduled-rules-evidence.md).
