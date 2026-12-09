# Design: Scheduled Spoiler Detection

## Goal

Accomplish [issue #31: schedule spoilers in advance](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/31)
by allowing operators to configure spoiler keywords ahead of a media release
and limit their detection eligibility to a defined time window. Running workers
must apply scheduled transitions automatically, and schedules must survive
coordinator and worker restarts.

This document records the goal and requirements for the feature. Scheduled
classification, the controlled-time test matrix, and the documentation audit
are implemented. Step 8 records final validation and supplementary performance
evidence in `documentation/scheduled-rules-evidence.md`.

## Current Behavior

Workers load keyword rules from the file selected by `detectors.tag_config`
(default `config/spoiler_tags.json`) at startup. Classification uses
case-insensitive whole-word matching. All configured unscheduled keywords remain
active, and changing the loaded rules requires a coordinator restart. The shared
configuration parser validates optional `scheduled_rules`, with parser and
startup validation tests. The handoff forwards the post's stored `received_at`
as classification evaluation time. Workers apply scheduled window eligibility
for each item without reading the current clock or requiring a restart at a
boundary. Controlled tests cover boundaries, backlog, fresh and suppressed
replay, retries, queue reopen, and shard rectification. A bounded POSIX
coordinator restart check preserves a known unfinished item's intake context
across the end boundary and verifies descendant cleanup after both runs.

## Required Behavior

- Each scheduled rule defines its keywords and timezone-aware start and end
  times. Normalize times to UTC and reject invalid windows, including missing
  timezone information and an end that is not later than the start.
- A scheduled rule is eligible when `start <= evaluation_time < end`: include
  the start boundary and exclude the end boundary.
- Scheduled keywords affect classification only during their eligible window.
  Existing unscheduled rules remain active. Overlapping rules must retain
  ordinary keyword matching and deterministic label identity.
- Running workers apply window transitions without manual restarts. Persisted
  schedules remain available after coordinator and worker restarts.
- Define and document one time policy for live, queued, and replayed posts,
  including backlog handling. Retries preserve the original evaluation context
  so crossing a schedule boundary cannot change an in-flight result.

## Scope and Compatibility

Schedules control detection eligibility. They do not expire or retract labels
already published.

Preserve real keyword classification, at-least-once queue delivery, and the
durable positive handoff: insert the label job before acknowledging its source
post. Preserve existing post-job identity inputs and the label identity formed
from the post URI, CID, and label value.

Keep classification in the detector and persistence behind the owning public
interfaces. Any schema changes must migrate existing databases and preserve
evaluation context during shard rectification. Read-only metrics adapters must
remain free of schema writes. Existing unscheduled configuration must remain
compatible.

## Completion Criteria

- Use a controlled clock to test before, at, and after both boundaries;
  timezone normalization; invalid windows; overlapping rules; unmatched posts;
  and existing unscheduled rules.
- Verify backlog and replay behavior, retries across boundaries, automatic
  transitions in running workers, and schedule persistence across restarts.
- Document configuration, timing policy, and any compatible migration in
  [runtime operations](documentation/operations.md) and the
  [agent guide](AGENTS.md).
- Attach reproducible results and implementation pull requests to issue #31.
  Record the normalized detector configuration used for verification.
- Pass the **Required quality gate** before issue closure: lint, coverage on
  Python 3.11 and 3.13, strict documentation, throughput, and Chromium E2E.
  Preserve real classification in the benchmark and the versioned requirements
  in `config/performance.json`.

## Implementation Plan

### 1. Define the Configuration — DONE

1. Add an optional `scheduled_rules` array to the existing tag-file format.
   Omission means no scheduled rules. Keep `tags`, `label_value`, and `version`
   and their current behavior.
2. Give each scheduled rule exactly three fields: `tags`, `starts_at`, and
   `ends_at`. Require a non-empty array of keyword strings and whole-second
   RFC 3339 timestamps: `YYYY-MM-DDTHH:MM:SS` followed by `Z` or `±HH:MM`.
   Support UTC years 0001–9999; reject fractional seconds and leap seconds.
   Use the file's existing `label_value` for every positive result.
3. Document this example; keep the repository's default tag file unchanged:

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

### 2. Define the Evaluation-Time Policy — DONE

1. Use `PostJob.received_at`, the timestamp captured at first intake, as
   `evaluation_time`. Apply the same policy to live Jetstream and JSON Lines
   replay. Newly accepted replay jobs use replay intake time, not `createdAt`
   or Jetstream `time_us`. Events at or below the stored stream cursor are
   skipped; existing queued jobs retain their first stored timestamp.
2. For queued posts, retries, and expired leases, reuse the stored
   `received_at`. Processing after a boundary must not change eligibility.
   For example, a post received inside a window remains eligible when the
   detector processes it after the window ends. Duplicate insertion of the
   same job must retain its first stored timestamp.
3. Retain the saved tag file across restarts. Load it once per worker and
   evaluate its windows for each item. Apply file edits through the existing
   stop, edit, restart procedure; keep the file unchanged while draining work
   whose results must remain reproducible.
4. Reuse the existing timestamp persistence and rectification paths in
   `Bluesky_interface/post_fetcher_interface.py`. No database migration is
   needed for this plan.

### 3. Parse and Validate Rules — DONE

1. Add `spoiler_interface/rules.py` as the public configuration parser shared
   by the coordinator and detector. Define immutable normalized rule values
   and a `load_rules(path)` function.
2. Normalize keywords with the existing trim, blank-removal, and exact-duplicate
   removal policy. Reject scheduled rules that have no keywords afterward.
   Preserve existing unscheduled configuration behavior.
3. Check the exact timestamp format above before `datetime.fromisoformat`.
   Convert to UTC and store integer UTC seconds so valid boundaries remain
   distinct. Reject UTC dates outside the supported range,
   malformed rules, non-string scheduled keywords, missing or unknown rule
   fields, invalid timestamps, and `starts_at >= ends_at`. Name the rule index
   and offending field in each error.
4. Make `load_detector()` in
   `spoiler_interface/spoiler_core/spoiler_detector.py` use `load_rules()`.
   In `coordinator.py`, validate the selected `detectors.tag_config` through
   this public parser before queue rectification or child startup, including
   dry-run mode. Resolve its path through `_path_argument()`.

### 4. Pass the Stored Timestamp to Classification — DONE

1. Add `evaluation_time: float | None = None` to `SpoilerItem` in
   `spoiler_interface/spoiler_interface.py`. Preserve two-argument construction
   for unscheduled inputs; scheduled classification must reject missing times.
2. In `SpoilerWorkerInterface.get_items()`, populate it from
   `delivery.job.received_at`. Update direct `SpoilerItem` construction in
   scheduling tests to supply an explicit timestamp; retain a compatibility
   test using two-argument construction with an unscheduled detector.
3. In `isSpoiler()`, pass `item.evaluation_time` to
   `detector.detect(item.text, evaluation_time=item.evaluation_time)`.
   Update detector test doubles to accept that keyword argument.
4. Keep `_Completion`, `_persist()`, acknowledgement ordering, captured claim
   attempts, and label identity unchanged. Publisher retries consume the
   existing label job and do not evaluate schedules again.

### 5. Evaluate Windows in the Detector — DONE

1. Extend `KeywordSpoilerDetector` to accept normalized scheduled rules;
   default to an empty collection. Compile all keyword patterns once using
   the existing case-insensitive whole-word expression.
2. Add the optional keyword argument `evaluation_time` to `detect()`. Preserve
   calls without it for unscheduled-only detectors. Require a finite numeric
   timestamp when scheduled rules exist; never substitute the current clock
   inside classification.
3. Match unscheduled patterns on every call. Match a scheduled rule only when
   `starts_at <= evaluation_time < ends_at`. Combine matches in configuration
   order and remove exact duplicate tags. Return positive only when a keyword
   matches.
4. Use this check for every item in the existing worker loop. Newly received
   posts automatically reflect window transitions without restarting workers.
   No timer process, polling service, or file watcher is needed.

### 6. Add Controlled-Time Tests — DONE

1. Add `tests/test_scheduled_rules.py`. Test omitted and empty schedules,
   normalization, equivalent UTC offsets, `Z`, invalid types, missing fields,
   naive timestamps, invalid separators, fractional and leap seconds, supported
   date limits, empty keywords, and equal or reversed boundaries.
2. Test matching at `start - 1`, `start`, `start + 1`, `end - 1`, `end`, and
   `end + 1` seconds. Cover overlaps, duplicate keywords, unscheduled matches,
   unmatched text, case differences, and whole-word boundaries.
3. Use explicit `PostJob.create(received_at=...)` values and a fake clock for
   intake and queue operations. Process new posts through the same detector
   and `SpoilerWorkerInterface` before, during, and after a window. Assert
   positive and negative outcomes without real-time sleeps.
4. Add backlog and replay tests: delay processing across both boundaries;
   replay old `createdAt` and `time_us` values at controlled intake times.
   Test fresh intake separately from cursor-suppressed duplicates. Assert
   skipped duplicates create no new work and pending jobs keep their timestamp.
   Assert that only the stored intake timestamp determines eligibility.
5. Extend the failure tests in `tests/test_pipeline.py`. Fail classification
   and label insertion, then retry across boundaries. Also reclaim an expired
   lease. Assert stable evaluation time, stable decisions under unchanged
   rules, durable positive handoff, and one logical label job.
6. Close and reopen temporary queues, reload the same rule file, and repeat
   classification across a boundary. Rectify post shards and verify that
   stored timestamps and outcomes survive. Test an existing unscheduled
   database without adding schema columns.
7. Extend `tests/test_runtime_paths.py` to reject invalid schedules before
   coordinator startup and verify the worker CLI loads saved schedules.
   Use `tests/process_harness.py` for bounded coordinator restart checks on
   POSIX. Seed temporary queues through their public APIs with predetermined
   post timestamps. Launch the coordinator, stop with a known job unfinished,
   advance the controlled time across a boundary, and relaunch with the same
   queues and rules. Assert the original evaluation timestamp, expected
   decision, one logical label job, and descendant cleanup after both runs.
   Use no live labeler or files under `data/`.

### 7. Update Documentation — DONE

1. Update `documentation/operations.md` with the configuration example, UTC
   conversion, inclusive start, exclusive end, intake-time policy, backlog and
   replay examples, restart behavior, and unchanged published labels.
2. Update `AGENTS.md` with the public parser ownership and `SpoilerItem`
   contract. State that schedule transitions are automatic, while file edits
   still require a restart. Record that this implementation needs no database
   migration.
3. Update the classification contract in `architecture.md` and
   `documentation/pipeline.md` to describe timestamp-based rule eligibility.
   Keep the dashboard's configuration display documented as file values; it
   does not prove a worker's loaded rules or a queued post's eligibility.

### 8. Validate and Attach Evidence — DONE

1. Run the focused scheduling and pipeline tests while implementing:

   ```shell
   python -m pytest tests/test_scheduled_rules.py tests/test_pipeline.py tests/test_runtime_paths.py
   ```

2. Run the complete local gate on POSIX so subprocess checks execute:

   ```shell
   python -m pylint coordinator.py Bluesky_interface label_publisher metrics spoiler_interface benchmarks tests
   python -m pytest -m "not e2e and not performance" --cov --cov-branch --cov-report=term-missing
   python -m pytest tests/performance -m performance -rA
   python -m mkdocs build --strict
   python -m playwright install chromium
   python -m pytest tests/e2e --browser chromium --tracing=retain-on-failure
   ```

3. Retain the existing all-positive benchmark and
   `config/performance.json` requirements. Record performance JSON and profile
   output using the procedure in `documentation/quality-gates.md`.
   Add a supplementary run with fixed intake timestamps, active scheduled
   keywords, and no unscheduled keywords. Keep every event positive through
   real classification; record rule count, throughput, and profile beside the
   existing baseline. This measurement does not change the required gate.
4. Add `documentation/scheduled-rules-evidence.md` with the source commit,
   normalized configuration, controlled timestamps, expected and observed
   outcomes, test results, and performance artifact references. Include the
   commands needed to reproduce the results.
5. Open a draft implementation PR linked to issue #31. Include rationale,
   validation, and the absence of a database migration. Add it to the public
   project board in `In review`. Attach the PR and evidence to the issue;
   close only after its acceptance criteria are verified and the **Required
   quality gate** passes. Move the PR to `Done` after merge.
