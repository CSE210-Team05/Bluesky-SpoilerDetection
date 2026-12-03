# Design: complete issue #18 — Automatic Spoiler Detection

Issue: [US-01: Automatic Spoiler Detection](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/18)

## User Story

As a Bluesky user,
I want posts containing spoilers to be automatically identified,
so that I don't accidentally encounter spoilers while browsing.

## Current state and scope

The keyword classifier, worker loop, and durable positive-result handoff are
implemented and verified. Tests cover matching boundaries, custom rules,
mixed replay/WebSocket classification, durable ordering, deterministic identity,
failure/retry behavior, stale claims, and abrupt worker recovery. The
overview, architecture, runtime guide, and agent guide now describe the keyword
detector's supported behavior.

The implementation plans below record the verification and documentation work.
Reproducible synthetic results, aggregate public intake, and passing quality
checks are recorded in [the evidence report](documentation/automatic-detection-evidence.md).
Issue #18 ends at durable classification and label enqueue. Live publication
belongs to #5/#19; contextual false positives and label correction belong to
#22; scheduled rules belong to #31. No new classifier or benchmark workload
is proposed here. Recovery guards use captured claim-attempt counts in the
existing schema; no database migration or benchmark-version change was needed.

## 1. Define and document the supported behavior

### What we need to accomplish

Describe exactly which posts are accepted, what the classifier matches, how
operators configure it, and the limitations of the keyword MVP.

### Implementation Plan

1. **DONE** — Document the reader's scope in `documentation/pipeline.md`: new
   `app.bsky.feed.post` create events, with classification of record text.
   Updates, deletes, image contents, and other collections are outside this
   processing path.
2. **DONE** — Document literal, case-insensitive whole-word matching and positive/negative
   decisions. Explain that matching a keyword is the MVP's classification rule,
   rather than proof that the text reveals a story outcome.
3. **DONE** — Add configuration instructions to `documentation/operations.md` for the
   `tags`, `label_value`, and `version` fields in `config/spoiler_tags.json`.
   Explain `detectors.tag_config` in a custom pipeline configuration and
   `python coordinator.py --config <pipeline-config.json>`. If metrics are
   enabled, point `metrics.tag_config` at the same file. Describe dashboard
   values as configuration-file values: its normalization, defaults, and
   refresh timing differ from the detector's loaded rules.
4. **DONE** — State that workers load rules at startup. Stop the coordinator, edit the
   configuration, and start it again; keep the file unchanged during
   verification and record the normalized detector configuration as evidence.
   Hot reload and scheduling are separate work.
5. **DONE** — Use synthetic positive and negative examples. Document known contextual
   limitations, including spoiler-free reviews and automotive uses of
   "spoiler", without adding #22's semantic changes to this issue.

Completion evidence: the documentation names the supported input, matching
rule, configuration procedure, restart requirement, and known limitations.

## 2. Correct stale detector documentation

### What we need to accomplish

Make the project overview and architecture describe the classifier that
actually runs.

### Implementation Plan

1. **DONE** — Replace the always-positive/throughput-mode statement under README's
   **Current boundaries** with the keyword behavior implemented by
   `KeywordSpoilerDetector.detect` and `isSpoiler`.
2. **DONE** — Replace the corresponding throughput-mode paragraph in architecture's
   **Spoiler Interface** section. Preserve the separation between pure
   classification and queue ownership. Correct its function signature to
   `isSpoiler(item, detector) -> (id, bool)`.
3. **DONE** — Explain the benchmark separately: version 2 uses matching input so every
   event is positive through real classification. An all-positive workload
   does not mean production classification is bypassed.
4. **DONE** — Search the relevant documentation for other detector-bypass claims and
   correct statements about this behavior. Check consistency with `AGENTS.md`,
   which already records real keyword matching.

Completion evidence: the overview, architecture, runtime guide, and agent guide
agree on classification. The strict documentation build succeeds.

## 3. Verify automatic processing in replay and live modes

### What we need to accomplish

Show that accepted posts reach the real classifier using the configured rules,
without per-post manual action.

### Implementation Plan

For subprocess checks, use the selected environment's Python executable and
the repository root as the working directory. Create a validated temporary
pipeline configuration with absolute database and tag-file paths, small shard
counts, and at least one detector/publisher per configured shard. Keep
publishers in dry-run mode. Disable metrics or use an unused loopback port;
disable browser auto-opening. Bound each run with a wall-clock timeout and
own its process tree using a Windows Job Object or POSIX process group.
Request graceful shutdown, then terminate and wait for any remaining owned
processes within a cleanup deadline. Verify all descendants stopped, including
on assertion failure; terminating only the coordinator can bypass its cleanup.

1. **DONE** — Extend `tests/test_runtime_paths.py` with a mixed replay fixture containing
   positive, negative, and ignored events. Use temporary tag configuration and
   temporary queue paths; exercise the real reader and detector interfaces.
2. **DONE** — Extend the existing controlled WebSocket fixture to feed known positive and
   negative create events into real post queues and the real detector. Mock
   transport only; keep parsing, classification, and persistence real.
3. **DONE** — Compare replay and WebSocket results for the same accepted inputs. Assert
   decisions, completed post counts, and the exact positive label identities.
   Ignored events must not become detector jobs.
4. **DONE** — Test custom configuration with a keyword absent from the default file so
   the checks detect an incorrectly wired `detectors.tag_config` path.
5. **DONE** — Run a bounded coordinator replay with temporary configuration and dry-run
   publishers. Require natural exit code `0` after reader EOF and no unexpected
   component failures. Assert every unique accepted post is acknowledged,
   both queues have zero dead jobs, and unique dry-run outputs match expected
   positive URI/CID/label identities. Check drained queues as an additional
   condition: depth excludes dead jobs and cannot prove completion by itself.
   Inspect durable handoff in interface tests before publishers consume jobs.
6. **DONE** — Record a bounded public Jetstream smoke run using
   `python coordinator.py --config <temporary-config.json> --max-events 100`.
   The limit counts Jetstream messages, not accepted posts, and does not bound
   reconnect time or queue draining; retain the harness's wall-clock timeout.
   Read final lifetime counters through the owning queue interfaces after
   shutdown. Require natural exit code `0` after the reader reaches its message
   limit, with no unexpected component failures. Require at least one accepted
   post, acknowledgements equal to accepted posts, and zero dead jobs in both
   queues. Record configuration and
   results. The sample need not contain a matching keyword; controlled
   fixtures establish positive behavior. Report missing live access, timeout,
   or a sample with no accepted posts as unverified.

Completion evidence: deterministic tests prove both reader modes feed the
configured classifier, and the bounded live run demonstrates actual intake
and automatic classification. Existing `data/` files remain untouched.

## 4. Strengthen classification and handoff assertions

### What we need to accomplish

Verify matching boundaries, exact result identity, negative handling, and the
order that prevents positive-label loss.

### Implementation Plan

1. **DONE** — Expand the keyword test in `tests/test_pipeline.py` into a parameterized
   matrix. With `spoiler` and `finale` configured, include:

   | Input | Expected decision |
   | --- | --- |
   | `SPOILER!` | Positive |
   | `(spoiler)` | Positive |
   | `The finale is here` | Positive |
   | `This spoilerish word is harmless` | Negative |
   | `spoiler_2` | Negative |
   | `An ordinary observation` | Negative |
   | Empty text | Negative |

   Also verify configured literal punctuation, trimmed/deduplicated tags, and
   an empty tag list using the existing configuration-loading tests. Keep
   expectations aligned with the current word-boundary rule.
2. **DONE** — Extend `test_detector_function_returns_only_id_and_decision` to cover a
   negative result and verify the returned input identifier is unchanged.
3. **DONE** — Extend `test_detector_handoff_is_idempotent` to assert the positive post's
   URI, CID, label value, detector version, and original reader timestamp.
   Use `LabelQueue.claim` and queue metrics instead of cross-component SQL.
4. **DONE** — Reuse the event synchronization in
   `test_label_write_does_not_block_classification_worker`: while label enqueue
   is blocked, the source remains leased and unacknowledged; after enqueue and
   `flush`, the label is claimable and the source is completed.
5. **DONE** — Verify negatives are acknowledged with no label job. Keep classifier
   throughput, positive output, and source completion assertions separate.
6. **DONE** — Ingest a mixed case through `ShardedPostQueue`, then create one
   `SpoilerWorkerInterface` per individual `PostQueue` in its `.shards`, sharing
   a `ShardedLabelQueue` for output. Choose identities that exercise multiple
   shards; assert aggregate completion and exact positive label identities.

Completion evidence: the tests assert observable decisions, durable output,
identity preservation, and commit-before-acknowledgement ordering.

## 5. Verify recovery, retries, and duplicate delivery

### What we need to accomplish

Ensure failures and expired leases cannot silently lose a positive result,
turn an error into a positive, or create a second logical label.

### Implementation Plan

**DONE** — Add focused scenarios to the existing pipeline/runtime tests, using temporary
databases, public queue APIs, controlled clocks, and synchronization events:

| Scenario | Required assertion |
| --- | --- |
| Classifier raises for one item in a mixed batch | Successful items complete; the failed item creates no label and follows retry/dead-job rules. |
| Label enqueue fails before commit | The source remains recoverable; a successful retry creates one durable label. |
| Source acknowledgement fails after label commit | Redelivery preserves the already-durable label and produces no duplicate logical label. |
| Lease expires and is reclaimed under the same or a different worker ID | The old claim attempt cannot acknowledge or retry the replacement's lease. |
| Duplicate input or repeated positive delivery | Deterministic identities prevent a second logical label, including across worker recreation. |
| Worker is forcibly terminated before label commit or after commit but before source acknowledgement | After restart and reclaim, each positive source has one logical label and completes without lost work. |

The original acknowledgement/retry checks omitted claim-attempt identity, so
same-ID reclaim could accept a stale operation. Reproduce this failure and guard both
operations against the specific claim attempt in the owning post queue and
handoff adapter. Reuse the captured attempt count where possible, keep logical
job IDs unchanged, and migrate existing databases if a schema change is needed.

For abrupt-crash checks, use process barriers to establish each handoff window,
terminate the worker without `close`/`flush`, and verify its death before
restart/reclaim. Graceful interface recreation proves orderly shutdown only.

Separate checkpoint replay from detector redelivery: replaying input may be
discarded at the durable cursor before classification. To verify label
idempotency, force a source-acknowledgement failure after the label commits,
reclaim that unacknowledged source, and confirm the second handoff attempts
enqueue while retaining one logical label.

Use synchronization events for assertions while writes are blocked, and call
`SpoilerWorkerInterface.flush` only after releasing them to inspect durable
outcomes. Release blocked writers and close interfaces in `finally` cleanup so
a failed assertion cannot hang the test. Use existing `now` parameters or
controlled clocks for lease and retry boundaries instead of long sleeps.
Exercise failure points through owning interface methods; keep SQL out of
consumers. Assert documented dead-job behavior when retry limits are exhausted
rather than claiming every failed input will eventually succeed.

Completion evidence: recovery tests cover each failure window, preserve pending
or dead work appropriately, and retain exactly one logical positive result.

## 6. Record evidence and satisfy the quality gate

### What we need to accomplish

Provide reproducible proof for every #18 acceptance criterion and a reviewable
change that passes the repository's required checks.

### Implementation Plan

1. **DONE** — Run focused detector, handoff, and recovery tests during implementation.
   Fix demonstrated gaps in the owning component and add assertions for the
   corrected behavior. Preserve unrelated work and all runtime databases.
2. **DONE** — Record fixture inputs, expected and actual outcomes, configuration/version,
   commit, Python version, commands, and the bounded live-run result. Keep
   committed evidence synthetic or aggregate; do not publish live post text,
   user identifiers, database contents, or generated reports.
3. **DONE** — Before opening or updating the implementation PR, install development
   dependencies and run the complete local gate:

   ```shell
   python -m pip install -r requirements.txt
   python -m pylint coordinator.py Bluesky_interface label_publisher metrics spoiler_interface benchmarks tests
   python -m pytest -m "not e2e and not performance" --cov --cov-branch --cov-report=term-missing
   python -m pytest tests/performance -m performance -rA
   python -m mkdocs build --strict
   python -m playwright install chromium
   python -m pytest tests/e2e --browser chromium --tracing=retain-on-failure
   ```

4. **DONE** — Preserve the 80% combined statement/branch coverage floor and the version 2
   benchmark's current 100 events/second minimum. Keep its real classification
   and all-positive workload. No benchmark-version or migration change is
   expected; document one only if actual implementation requires it.
5. **DONE** — Run the POSIX named-pipe Chromium E2E fixture in a supported environment;
   its existing Windows skip is not passing E2E evidence. Require the stable
   **Required quality gate**, including Python 3.11/3.13 CI coverage.
6. **DONE** — Use a Conventional Commit/PR title, link #18, and explain the documentation
   changes, tested behavior, results, and any operational implications. Update
   `AGENTS.md` alongside any actual contract changes. Put the PR on the public
   project board in **In review**, moving it to **Done** after merge.
7. **DONE** — Link merged implementation and evidence from #18. Close the issue only
   after its acceptance criteria are satisfied; distinguish deterministic
   transport fixtures from the actual public Jetstream run in the results.

Completion evidence: reproducible results, matching documentation, passing
required checks, and merged implementation linked to the issue. Writing this
design alone does not complete any runtime verification.

## Implementation order

Before test work, prepare a Python 3.11-or-newer development environment, install
`requirements.txt`, and run the existing focused detector/handoff tests to
record a baseline. Run subsequent commands from the repository root using that
environment. Baseline failures need to be understood before assessing new ones.

Complete sections 1–2 first, then build the deterministic matching and handoff
checks in section 4. Use those fixtures for the reader-mode checks in section 3,
add recovery checks from section 5, and finish with section 6's validation and
review. Reuse existing passing behavior; add code only to fix demonstrated gaps.
