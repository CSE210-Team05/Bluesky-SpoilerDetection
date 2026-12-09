# Detection rules

Detection decides whether a post's text looks like a spoiler. It is a keyword
match: simple, predictable, and easy to reproduce, at the cost of context.
This page explains exactly how a decision is made.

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

A tag matches when it appears in the post text as a whole word, ignoring
case. Any match makes the decision positive; no match makes it negative.
