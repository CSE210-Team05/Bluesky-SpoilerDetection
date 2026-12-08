# Design: Scheduled Spoiler Detection

## Goal

Accomplish [issue #31: schedule spoilers in advance](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/31)
by allowing operators to configure spoiler keywords ahead of a media release
and limit their detection eligibility to a defined time window. Running workers
must apply scheduled transitions automatically, and schedules must survive
coordinator and worker restarts.

This document records the goal and requirements for the feature. The scheduling
feature is not yet implemented.

## Current Behavior

Workers load keyword rules from the file selected by `detectors.tag_config`
(default `config/spoiler_tags.json`) at startup. Classification uses
case-insensitive whole-word matching. All configured keywords remain active,
and changing the loaded rules requires a coordinator restart. There is no
schedule configuration or scheduling test coverage.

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
