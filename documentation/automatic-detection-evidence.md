# Automatic detection verification

Issue [#18](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/18)
ends at automatic classification and durable label enqueue. The public smoke
check uses dry-run publishers; it does not establish live label distribution.

## Public Jetstream intake

On December 2, 2026 at 22:43 UTC, source commit
`4db7bb75caf448d5c802361fd124255b66c1cb57` ran on Ubuntu with Python 3.12.3:

```shell
python tests/jetstream_smoke.py --commit 4db7bb75caf448d5c802361fd124255b66c1cb57 --timeout 60
```

The harness invoked `python coordinator.py --config <temporary-config.json>
--max-events 100`. Both queue types had two temporary shards, with two detector
and two dry-run publisher workers. Metrics and browser opening were disabled.
The normalized startup rules were `tags: ["spoiler"]`, `label_value: "spoiler"`,
and `version: "keyword-v1"`. Rules remained unchanged during the run. The active
pipeline's four public Jetstream endpoints were retained, starting with
`wss://jetstream1.us-west.bsky.network/subscribe`.

| Observation | Result |
| --- | --- |
| Jetstream messages received | 100 |
| Accepted unique posts | 60 |
| Source acknowledgements | 60 |
| Invalid messages | 0 |
| Positive labels enqueued / dry-run published | 0 / 0 |
| Available / leased / dead jobs, both queues | 0 / 0 / 0 |
| Natural coordinator exit | 0 after reader message limit |
| Elapsed time / wall-clock bound | 1.785 / 60 seconds |
| Unexpected component failures | None |
| Owned descendants after cleanup | Stopped |

This sample proves real intake and automatic classification; it contained no
matching keyword. Controlled replay and WebSocket fixtures separately prove
positive decisions and exact durable label identities. An empty queue alone
does not establish success: the harness also checks accepted and acknowledged
lifetime counters through the owning interfaces. Timeout, unavailable intake,
or no accepted posts is reported as unverified.

Only aggregate evidence is retained here. Live text, user identifiers, databases,
and raw logs are not committed. All databases and raw logs used by the harness
are temporary; existing `data/` state is untouched.

## Focused recovery regression

The focused recovery cases ran on Ubuntu/Python 3.12.3 against the source tree
committed as `0c9ed257e7704d0c27119495f024c62c4cf1796b`, merged in
[PR #57](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/57):

```shell
python -m pytest tests/test_pipeline.py -k "stale_claim or mixed_classifier_failure or failed_handoff or expired_claim or async_old or abrupt_worker"
```

All 12 selected cases passed. Before the fix, both same-ID stale-claim cases
failed: the old attempt could acknowledge or retry its replacement's lease.
Different-ID cases already rejected stale operations. Post completion/retry
now require the captured attempt count and an unexpired lease; the handoff
adapter forwards that count. The existing schema and logical identities remain
unchanged. Direct post-queue clients must supply `attempt_count`.

| Synthetic failure | Expected and observed durable outcome |
| --- | --- |
| One classifier exception in a three-item mixed batch | Positive and negative complete; failed item retries once and becomes one dead job at its two-attempt limit, with no label. |
| Label enqueue raises before commit | Source retries with no durable label; recreated worker completes it with one label. |
| Source acknowledgement fails after commit | Label survives; source redelivery attempts the same label ID again and completes with one logical label. |
| Same-ID or different-ID reclaim | Old acknowledgement and retry reject the replacement lease; its captured attempt can complete it. |
| Expiry before reclaim | Completion and retry reject at the lease boundary; reclaim increments the attempt count. |
| Old asynchronous completion blocked across same-ID reclaim | Old completion cannot acknowledge or retry the replacement; positive label remains durable. |
| Forced death before label commit | No label exists at the barrier; restart/reclaim creates one and completes the source. |
| Forced death after commit, before source acknowledgement | One label exists at the barrier; restart/reclaim preserves it and completes the source. |

Crash checks use spawned workers with fresh queue instances and pipe barriers.
They kill the worker without `close` or `flush`, verify process death, then
restart/reclaim. Graceful worker recreation is tested separately. Blocked
thread writers are released in `finally` before flushing. Clocks control
leases/retries; no long sleeps establish those boundaries. Queue observations
use owning public interfaces, and all inputs and databases are synthetic.

## Deterministic fixture inputs and results

Run the detector, handoff, and runtime suites from the repository root using
the development environment:

```shell
python -m pytest tests/test_pipeline.py tests/test_runtime_paths.py
```

The source tree committed as `0c9ed257e7704d0c27119495f024c62c4cf1796b`
passed all 110 cases on Ubuntu/Python 3.12.3. Expected and observed decisions
agree in the following whole-word matrix with `tags: ["spoiler", "finale"]`,
`label_value: "spoiler"`, and `version: "keyword-v1"`:

| Synthetic text | Expected / observed |
| --- | --- |
| `SPOILER!` | Positive / positive |
| `(spoiler)` | Positive / positive |
| `The finale is here` | Positive / positive |
| `The FINALE spoiler is here` | Positive / positive; both tags match |
| `This spoilerish word is harmless` | Negative / negative |
| `spoiler_2` | Negative / negative |
| `An ordinary observation` | Negative / negative |
| Empty text | Negative / negative |

Configuration cases verify that `" finale "`, `"finale"`, and `""` normalize
to one `finale` tag; an empty tag list yields no match. Literal `plot.twist`
matches `PLOT.TWIST!` and rejects `plotXtwist`; literal `c++` matches `C++!`.
Positive and negative `isSpoiler` results preserve the input identifier.

The reader-mode fixtures load `tags: ["orbitfall"]`, `label_value: "spoiler"`,
and `version: "runtime-fixture-v1"`. `orbitfall` is absent from the default
configuration, and the coordinator-generated detector command is separately
tested with this custom rules path. Acceptance time is controlled at `1000.0`:

| Sequence and event | Synthetic record text | Expected / observed |
| --- | --- | --- |
| 1, post create | `ORBITFALL! A synthetic ending.` | Positive / positive |
| 2, post create | `An ordinary observation` | Negative / negative |
| 3, post create | `(orbitfall) is announced.` | Positive / positive |
| 4, post update | `ORBITFALL! Ignored input.` | Ignored / ignored |
| 5, post delete | `ORBITFALL! Ignored input.` | Ignored / ignored |
| 6, like create | `ORBITFALL! Ignored input.` | Ignored / ignored |
| 7, identity event | No record text | Ignored / ignored |

Replay and controlled WebSocket transport produce the same three decisions,
three source acknowledgements, and exactly these two durable identities:

```text
at://did:plc:runtime-test/app.bsky.feed.post/1 | cid-1 | spoiler
at://did:plc:runtime-test/app.bsky.feed.post/3 | cid-3 | spoiler
```

Both jobs retain `runtime-fixture-v1` and reader timestamp `1000.0`. These are
synthetic identifiers. The negative and ignored inputs create no label jobs.
The controlled connection test also verifies endpoint recovery and one invalid
message: eight received, three accepted, one invalid. Only transport is mocked.

The bounded coordinator replay adds a duplicate sequence-1 event. It naturally
exits with code 0 after EOF, acknowledges three unique posts, emits the same
two unique dry-run identities, and leaves zero dead or active jobs. The mixed
sharded handoff separately processes 12 posts across multiple post shards with
six positive labels and six negatives; label URI, CID, value, detector version,
and original acceptance timestamp remain intact. A blocked label write leaves
its source leased and unacknowledged until durable enqueue completes.

## Complete local validation

The development environment was installed from `requirements.txt` and commands
ran from a tracked-source snapshot on Ubuntu local disk using Python 3.12.3.
The snapshot committed as `9c6e43a4d325524573d16b49ef5b5163e7fead7e` passed:

```shell
python -m pip install -r requirements.txt
python -m pylint coordinator.py Bluesky_interface label_publisher metrics spoiler_interface benchmarks tests
python -m pytest -m "not e2e and not performance" --cov --cov-branch --cov-report=term-missing
python -m pytest tests/performance -m performance -rA
python -m mkdocs build --strict
python -m playwright install chromium
python -m pytest tests/e2e --browser chromium --tracing=retain-on-failure
```

| Local check | Observed result |
| --- | --- |
| Pylint | Pass, 10.00/10 |
| Unit/integration tests | 110 passed |
| Combined statement/branch coverage | 90.13%, above 80% |
| Version 2 throughput | 250 events in 1.741 seconds; 143.6 events/s, above 100 |
| Strict MkDocs | Pass |
| Chromium installation | Successful |
| POSIX named-pipe Chromium E2E | 1 passed; no platform skip |

The upstream pytest-playwright fixture emits a deprecation warning about
session-scoped instance-method fixtures; the browser test passes. Native
Windows skips of the named-pipe or process-group tests are not passing evidence.

The earlier recovery snapshot had a local throughput failure at 71.7 events/s.
Its profile spent 2.865 of 3.483 seconds (82%) in SQLite commits. One justified
rerun of unchanged code and workload passed at 146.3 events/s; both observations
were recorded in PR #57. Later complete local gates also passed. No threshold,
durability setting, workload, or benchmark version was relaxed. Generated
coverage, profile, site, and browser files remain outside committed source.

## Gate and migration audit

The issue implementation leaves `pyproject.toml`'s combined statement/branch
coverage floor at 80%. `config/performance.json` still specifies benchmark
version 2, 250 events, and a minimum of 100 events/s. The benchmark still
classifies every matching synthetic input with the real keyword detector and
exercises durable post ingestion, positive-label enqueue, publisher claim,
and acknowledgement. It contains no unconditional classification shortcut.

Comparison with the pre-verification source commit `9155d8a` shows no changes
to those gate settings, `benchmarks/pipeline_throughput.py`, or the stable
`Checks` workflow. The claim guard reuses the existing `attempt_count` field:
no schema migration or benchmark-version change is required. Queue logical
identities, FULL synchronization, and preservation of runtime state remain
unchanged. The process-local WAL anchor lifecycle is documented in the agent
and architecture guides.

## Required CI and POSIX browser evidence

The [recovery PR's Checks run](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/actions/runs/46999140697)
is a successful `pull_request` run for exact head
`0c9ed257e7704d0c27119495f024c62c4cf1796b`. Every component and the stable
aggregate gate passed before merge:

| CI job | Verified result |
| --- | --- |
| Lint | Pass |
| Python 3.11 unit/integration coverage | 110 passed; 90.13% combined coverage |
| Python 3.13 unit/integration coverage | 110 passed; 90.13% combined coverage |
| Pipeline throughput | Pass against unchanged version 2 gate |
| Render documentation | Pass in strict mode |
| Chromium E2E | `test_coordinator_renders_processed_event_in_local_dashboard[chromium]` ran on Ubuntu; 1 passed |
| Required quality gate | Pass |

The browser-job log confirms actual named-pipe execution with no platform skip.
Local POSIX runs also pass that case. Coverage and browser jobs report upstream
dependency deprecation warnings but remain successful; their assertions and
configured gates are enforced. Subsequent evidence PRs pass their own exact-head
required checks before merge rather than relying solely on this earlier run.

## Merged implementation and review metadata

Each step is merged into `18-us-01-automatic-spoiler-detection`, with its DONE
marker committed separately after merge. The implementation links are:

| Plan area | Merged pull requests |
| --- | --- |
| Supported input, matching, configuration, restart and limitations | [#35](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/35), [#36](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/36), [#37](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/37), [#38](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/38), [#39](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/39) |
| Corrected detector and benchmark documentation | [#40](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/40), [#41](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/41), [#42](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/42), [#43](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/43) |
| Matching, identity, durable ordering, negatives and sharded handoff | [#44](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/44), [#45](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/45), [#46](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/46), [#47](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/47), [#48](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/48), [#49](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/49) |
| Replay, controlled WebSocket, parity and custom configuration | [#50](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/50), [#52](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/52), [#53](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/53), [#54](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/54) |
| Bounded coordinator replay and actual public Jetstream smoke | [#55](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/55), [#56](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/56) |
| Failure, retry, stale-claim and abrupt-crash recovery | [#57](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/57) |
| Focused results, fixture evidence, complete local gate, policy and CI | [#58](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/58), [#60](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/60), [#61](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/61), [#62](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/62), [#64](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/64) |

The metadata audit verifies Conventional Commit-style titles and #18 references.
It corrects the first documentation PR's default template/title and replaces
the stacked PRs' obsolete outage-pending descriptions with their final merge
status. The initial documentation PRs are also recorded as merged on the
[public delivery board](https://github.com/orgs/CSE210-Team05/projects/5).
Active implementation/evidence PRs use **In review** and move to **Done** only
after merge. The WAL lifecycle and required claim-attempt argument are documented
in `AGENTS.md` and the architecture guide; no schema or benchmark-version change
is needed. PR validation records retain local limitations and require the stable
CI gate before merge.

## Issue #18 acceptance audit

All six acceptance criteria have implementation and reproducible evidence:

| Acceptance criterion | Evidence |
| --- | --- |
| Supported keyword MVP scope, configuration and limitations; corrected stale descriptions | `pipeline.md`, `operations.md`, README, architecture and agent guide; merged documentation PRs #35–43. |
| Accepted replay/live posts classify automatically using active rules | Mixed replay and controlled WebSocket fixtures, custom coordinator command, bounded coordinator replay, and the actual 100-message public intake above; PRs #50 and #52–56. |
| Case, whole-word/punctuation boundaries, configured tags and negatives | Parameterized matching/configuration matrix and unchanged identifier results; PRs #44–45. |
| Exact positive identity and durable enqueue before source ack; no negative labels | Handoff identity, blocked-writer ordering, negative and mixed-shard cases; PRs #46–49. |
| Mixed errors, expired leases and replay/retry preserve results without duplicates | Captured-attempt guard, recovery scenarios, repeated handoff and both abrupt-crash windows; PR #57. |
| Reproducible inputs/outcomes/version and passing required checks; linked implementation | This evidence report, exact-head Python 3.11/3.13 coverage and actual POSIX Chromium logs, merged evidence PRs, and [metadata audit PR #65](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/65). |

The public run establishes actual intake and automatic classification of 60
accepted posts. Its lack of positive matches is explicit; deterministic
transport fixtures establish positive output. Dry-run publication is used only
to drain the verification pipeline. Live label distribution, contextual
correction, and rule scheduling remain the separate issues identified by the
design. Runtime state and generated reports are preserved outside Git.
