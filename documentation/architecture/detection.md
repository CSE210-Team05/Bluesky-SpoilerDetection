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
are described in [Operations: spoiler tags](../operations.md#spoiler-tags), and
rules limited to a time window in
[scheduled rule configuration](../operations.md#scheduled-rule-configuration).

Each worker loads the file once, at startup. Editing it has no effect until
the coordinator is restarted.

## Keyword matching

The detector matches each tag literally and case-insensitively against the
post text. A match must be a whole word: the tag may not be immediately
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
