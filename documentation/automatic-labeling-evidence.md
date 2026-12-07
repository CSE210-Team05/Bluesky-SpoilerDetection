# Automatic labeling evidence (US-02)

This is the record for issue
[#19](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/19).
Fill in each `____` after following the
[verification procedure](automatic-labeling-verification.md). Record times in
UTC. Never paste credentials, app passwords, tokens, raw configuration files,
or SQLite databases.

!!! note "Status"
    Not yet run. Replace this note with the run date and result after the
    live verification.

## Run

| Field | Value |
| --- | --- |
| Date (UTC) | ____ |
| Operator | ____ |
| Source commit | ____ |
| Operating system / Python | ____ |
| Normalized rules (`rules.json`) | ____ |
| Stream ID | ____ |
| Author allowlist (`reader.author_dids`) | ____ |
| Labeler DID | ____ |
| Ozone service URL | ____ |
| Moderator account PDS | ____ |
| Pipeline settings | 1 post shard, 1 label shard, 1 detector, 1 live publisher |

## Timeline

| Event | Time (UTC) |
| --- | --- |
| Coordinator started | ____ |
| Reader connected (`"connected": true`), endpoint ____ | ____ |
| Positive post created | ____ |
| Negative control post created | ____ |
| Positive publication shown in Stats for Nerds | ____ |
| Coordinator stopped | ____ |
| `label_query.py` run(s) | ____ |
| Subscriber observation(s) | ____ |

## Controlled posts

| Post | Link | AT URI | CID | Text |
| --- | --- | --- | --- | --- |
| Positive | ____ | ____ | ____ | ____ |
| Negative control | ____ | ____ | ____ | ____ |

## Pipeline counters

| Counter | Expected | Observed |
| --- | --- | --- |
| Posts ingested / acknowledged | 2 / 2 | ____ |
| Label jobs enqueued / published | 1 / 1 | ____ |
| Available / leased / dead, both queues | 0 / 0 / 0 | ____ |
| Publisher halt or restart | None | ____ |

## Label query

Paste the `label_query.py` JSON, or attach it and summarize:

| Field | Positive | Negative control |
| --- | --- | --- |
| `result` | ____ | ____ |
| Source DID (`src`) | ____ | n/a |
| Label value / `neg` | ____ | n/a |
| Label CID matches the post CID | ____ | n/a |
| Label created (`cts`) | ____ | n/a |
| Active labels from the labeler | ____ | ____ |
| Overall `status` | ____ | |

## Subscriber view

| Field | Value |
| --- | --- |
| Subscriber account (handle only) | ____ |
| Labeler subscribed; Spoiler preference | ____ |
| Client and version | ____ |
| Positive post: warning shown as Spoiler? Time (UTC) | ____ |
| Negative control: warning shown? Time (UTC) | ____ |
| Screenshots attached | ____ |

## Acceptance criteria

| # | Criterion | Evidence | Result |
| --- | --- | --- | --- |
| 1 | A post classified as a spoiler receives a real `spoiler` label without manual labeling | Pipeline counters; label query; `test_jetstream_spoiler_post_becomes_exactly_one_cid_scoped_ozone_label` | ____ |
| 2 | The label references the exact URI/CID and the service DID; a subscriber sees Spoiler | Label query; subscriber view | ____ |
| 3 | The negative control receives no label | Label query; subscriber view; `test_negative_only_stream_sends_nothing_to_ozone` | ____ |
| 4 | Failures and restarts retain work; duplicates create no second publication | [Criterion 4](#criterion-4-retry-restart-and-duplicate-delivery) | ____ |
| 5 | Complete live path verified with controlled posts | This record | ____ |
| 6 | Docs, quality gate, linked PRs and evidence | PR(s) ____; Required quality gate run ____ | ____ |

## Criterion 4: retry, restart, and duplicate delivery

The live procedure does not deliberately crash a worker. Criterion 4 is covered
by these automated tests, which use temporary databases and a fake Ozone
transport, and by service evidence recorded for issue #5:

- `tests/test_automatic_labeling.py::test_publisher_crash_after_ozone_accepts_keeps_one_logical_publication`:
  a spawned publisher dies after Ozone accepted the label and before the queue
  acknowledged it; a restarted worker resends the job, receives
  `DuplicateExternalId`, and acknowledges one publication.
- `tests/test_automatic_labeling.py::test_same_post_from_two_jetstream_sequences_is_published_once`:
  the same post delivered under two Jetstream cursors, before and after the
  first publication, produces one label job and one `emitEvent`.
- `tests/test_pipeline.py::test_abrupt_worker_crash_preserves_one_logical_positive`
  and `test_failed_handoff_recreates_worker_without_duplicate_label`: detector
  crashes and handoff failures keep one logical label job.
- `tests/test_publisher_failures.py`: transient, rate-limited, and permanent
  publication failures, publisher halts, and stale claims retain or
  dead-letter work as documented in [failure handling](operations.md#failure-handling).
- [Ozone publication evidence](ozone-publication-evidence.md): real-service
  [duplicate delivery](ozone-publication-evidence.md#duplicate-delivery-check-on-2026-12-05),
  [lost-response retry](ozone-publication-evidence.md#lost-response-retry-on-2026-12-05),
  and [publisher-process restart](ozone-publication-evidence.md#publisher-process-restart-on-2026-12-05)
  on 2026-12-05.

| Field | Value |
| --- | --- |
| Commit and date of the passing test run | ____ |
| Required quality gate run link | ____ |

## Deviations and notes

____

## Cleanup

| Step | Done (UTC) |
| --- | --- |
| Coordinator and children stopped | ____ |
| Temporary folder deleted | ____ |
| Ozone correction of test label (optional) | ____ |
| Test posts deleted (optional) | ____ |
