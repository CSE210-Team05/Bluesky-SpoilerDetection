# Scheduled rule evidence

This report covers [issue #31](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/31)
and the implementation in `DESIGN.md`. Schedules control detection eligibility;
they do not expire or retract published labels. No live labeler or runtime files
under `data/` are used for verification.

## Source and implementation

The feature base after Steps 1–7 is
`e8c14d185b4ba39451698bfe85977495eaf4a23d`. Step 8 adds reproducible supplementary
measurement and evidence in implementation commit
`e553204084aacb63f75b4772c3de2b35ee7c365d`. The measurement run uses PR head
`f8687e99ab4b786f50d59485913db2ab59c8ed14` and CI merge source
`fec4d483c7db4add86a9e213804b088449e7f9e7`, recorded in scheduled JSON.
The evidence is presented in
[draft PR #87](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/87)
against `31-feat-schedule-spoilers-in-advance`; the issue remains open pending
human acceptance and merge.

| Step | Implementation PR |
| --- | --- |
| Configuration | [#78](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/78) |
| Intake-time policy | [#79](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/79) |
| Shared parser and startup validation | [#80](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/80) |
| Stored timestamp handoff | [#81](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/81) |
| Per-item scheduled classification | [#83](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/83) |
| Controlled tests and bounded restart | [#84](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/84) |
| Documentation audit | [#86](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/86) |
| Validation and supplementary evidence | [#87](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/87) |

The original post URI, CID, and label value still determine label identity.
Positive source jobs are acknowledged only after durable label insertion.
The existing `received_at` persistence and rectification preserve evaluation
context without a database migration. The required benchmark stays version 2,
250 all-positive events, and at least 100 events/s.

## Controlled configurations and outcomes

All times below are normalized integer UTC Unix seconds. Saved rules are loaded
through the shared public parser, and real case-insensitive whole-word matching
produces the decisions. Test clocks control intake/queue operations; production
classification does not read the current clock.

| Test family | Normalized detector configuration |
| --- | --- |
| Same-worker boundaries and delayed mixed batch | No unscheduled tags; `("example movie",)` at `[10,20)`; label `cw`; version `window-worker-v1`. |
| Backlog, replay, reopen, post-shard rectification | No unscheduled tags; `("example movie",)` at `[10,20)`; label `spoiler`; version `controlled-time-v1`. |
| Failure retries | No unscheduled tags; `("spoiler",)` at `[100,110)`; label `spoiler`; version `schedule-failure-v1`. |
| Same-worker expired lease | No unscheduled tags; `("spoiler",)` at `[10,20)`; label `spoiler`; version `test-v1`. |
| Coordinator restart | No unscheduled tags; `("orbitfall",)` at `[10,20)`; label `spoiler`; version `scheduled-restart-v1`. |
| Worker CLI | Unscheduled `("spoiler",)`; scheduled `("finale",)` at `[0,1)`; label `cw`; version `scheduled-config-v1`. |
| Overlapping matching | Unscheduled `("always","shared")`; scheduled `("shared","second","Movie")` at `[10,20)` and `("first","second","movie")` at `[5,25)`; label `spoiler`; version `keyword-v1`. |
| Supplementary throughput | No unscheduled tags; `("spoiler",)` at `[10,20)`; label `spoiler`; version `scheduled-throughput-v1`; every intake timestamp `15`. |

For `[10,20)`, the same worker processes matching posts received at
`9,10,11,19,20,21`: expected decisions are **negative, positive, positive,
positive, negative, negative**. The delayed batch runs at processing time `30`
with the same decisions and three logical positive labels. This covers before,
at, and after both boundaries without advancing time through sleeps.

| Scenario | Expected outcome and asserted observation |
| --- | --- |
| Backlog intake `9`, processing `15` or `25` | Negative even after the start. |
| Backlog intake `10` or `19`, processing `25` | Positive even after the end. |
| Intake `20`, processing `25` | Negative at the exclusive end. |
| Fresh replay intake `9`, `15`, or `21`; old source timestamp `1`; processing `25` | Negative, positive, negative, determined by replay intake alone. |
| Replay cursor `1000000`, then equal cursor and older `999999` with a previously unseen URI | Both suppressed; one pending original job retains intake `15`. |
| Classification failure: intake `99`, retry `104`, window `[100,110)` | Two real negative classifications with evaluation time `99`; no label. |
| Classification, enqueue, or source-ack failure: intake `105`, retry `111` | Positive decision remains stable; one logical label; durable insert precedes source acknowledgement. |
| Same-worker reclaim: intake `12.5`, processing `15` then `21` | Positive twice; older captured claim cannot retry or acknowledge the replacement lease. |
| Queue reopen and same rules reloaded at `25` | Original intake `15` remains positive; schema columns unchanged; acknowledged-label history still deduplicates publication. |
| Leased generation rectified into two post shards; processing `40` | Intakes `9,10,19,20`, cursor `4`, counters, and negative/positive/positive/negative decisions survive. |
| Bounded coordinator restart from processing `15` to `100` | Intake `9` acknowledged negative before stop; intake `15` held unfinished, reclaimed after expiry, then classified positive at `100`; two source acknowledgements, one publication, no surviving descendants. |
| Saved schedule worker CLI, processing `100` | Intake `0` positive; intake `1` negative; label intake context remains `0`. |

The parser matrix covers omitted/empty schedules, keyword normalization,
equivalent timezone offsets, `Z`, UTC date limits, invalid types/fields,
timezone omission, separators, fractional/leap seconds, and equal/reversed
windows. Matching checks include overlaps, exact duplicate matches,
unscheduled rules, unmatched text, case differences, and whole-word
boundaries. Tests reject absent, boolean, non-numeric, and non-finite evaluation
timestamps for scheduled detectors, including unscheduled matches.

The bounded restart uses `tests/process_harness.py` to own the coordinator and
descendants. `tests/scheduled_runtime_fixture.py` controls clocks in owned
children and holds a synthetic item before real classification. Readiness and
cleanup deadlines use real monotonic time. Rules, queues, probes, logs, and
supervision state stay in temporary directories.

## Validation results

[Linux measurement run 48212729798](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/actions/runs/48212729798)
passed on the CI source above. Both Python 3.11 and 3.13 ran all POSIX tests,
including the bounded coordinator restart and descendant cleanup:

| Check | Observed result |
| --- | --- |
| Python 3.11 unit/integration | 449 passed, 2 deselected; 92.83% combined coverage. |
| Python 3.13 unit/integration | 449 passed, 2 deselected; 92.83% combined coverage. |
| Full Pylint | Passed. |
| Strict MkDocs | Passed. |
| Required throughput | Passed at 271.295900 events/s. |
| Supplementary scheduled measurement | Completed 250 real positive publications; 92.725064 events/s, below the informational reference threshold. |
| Chromium E2E | Passed. |
| Required quality gate | Passed. |

Coverage artifacts:
[Python 3.11](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/actions/runs/48212729798/artifacts/16241641511)
and [Python 3.13](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/actions/runs/48212729798/artifacts/16241256862).

This workspace is Windows with Python 3.13.5 and has no installed WSL distro
or container runtime. A complete local POSIX gate cannot run here. The final
PR's Linux CI executed the POSIX subprocess tests and every required command;
CI evidence is reported separately from native Windows results.

Native verification on measurement source `e553204084aacb63f75b4772c3de2b35ee7c365d`:

| Check | Observed result |
| --- | --- |
| Focused scheduling/pipeline/runtime suite | 271 passed, 2 failed, 3 POSIX skips. |
| Supplementary benchmark tests | 3 passed; actual classification at intake `15`/processing `100`, durable completion counters, baseline defaults, and a non-gating CLI result below the reference threshold. |
| Full coverage suite | 444 passed, 2 failed, 3 POSIX skips, 2 deselected; 92.90% combined coverage. |
| Full Pylint | Four existing Windows findings for POSIX APIs: `os.killpg`, `signal.SIGKILL`, `os.O_NONBLOCK`, `os.mkfifo`. Changed benchmark/test files pass lint. |
| Strict MkDocs and diff whitespace | Passed. |
| Chromium installation | Passed. |
| Browser E2E | 1 skipped: POSIX named-pipe fixture. |

Both suite failures are unchanged Windows limitations:
`test_label_database_rectification_preserves_backlog_and_publication_history`
fails with WinError 32 when removing an open SQLite file, and
`test_metrics_http_port_reuses_closed_address_not_active_listener` has a POSIX
active-bind expectation. The native complete gate did **not** pass.

## Performance artifacts

The required baseline executes ordinary unscheduled `("spoiler",)` matching,
label `spoiler`, version `throughput-v2`, with current intake timestamps.
The supplementary measurement reuses that durable workload with the scheduled
configuration above and fixed intake `15`. Both classify every event through
the real detector and publish through a no-network client. Schema preparation
is outside timing; the timed region includes job construction, durable intake,
classification, asynchronous label persistence, and publication acknowledgement.

CI runs the baseline and supplementary measurement sequentially on the same
Ubuntu runner/Python interpreter. The `pipeline-performance` artifact contains
`pipeline.json`, `pipeline.prof`, `pipeline.txt` and
`scheduled_pipeline.json`, `scheduled_pipeline.prof`, `scheduled_pipeline.txt`.
Scheduled JSON also records source commit, normalized rules, rule count,
runtime, fixed timestamp, and observed completion counters.

The paired
[pipeline-performance artifact](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/actions/runs/48212729798/artifacts/16240058672)
was downloaded for inspection and retained locally in the ignored
`performance-results/step8-linux/` directory. Runtime: Python 3.13.18,
`Linux-7.0.0-1020-azure-x86_64-with-glibc2.43`.

| Measurement | Events | Elapsed seconds | Events/s | Comparison with 100 events/s |
| --- | --- | --- | --- | --- |
| Required baseline | 250 | 0.921503 | 271.295900 | Passed. |
| Supplementary scheduled | 250 | 2.696143 | 92.725064 | Below the reference threshold; completion succeeded. |

The supplementary counters report 250 ingested, acknowledged, positive labels,
and publications, with zero remaining jobs. Its profile records 250 real
`detect()` calls. SQLite commits take 0.629 seconds of the baseline's
0.919-second profile and 2.228 seconds of the scheduled run's 2.693-second
profile; scheduled classification takes about 0.001 seconds. These single
250-event samples do not establish a general scheduling cost. The profiles
show where each run spent time, and the lower supplementary result is retained
without a manual rerun or threshold change.

The supplementary result's `passed` field is only a comparison with the
baseline threshold; it is not a new scheduled throughput gate. Failed or missing
supplementary execution is unverified, even if the required baseline passes.
Workflow artifacts expire after 14 days; retain the JSON and profiles if needed
for longer comparison. This report retains measured values and reproduction
commands independently of artifact availability.

Native measurements were run once each, sequentially, on Windows 11/Python
3.13.5. The ignored `performance-results/step8-native/` directory retains both
JSON files and profiles:

| Measurement | Events | Elapsed seconds | Events/s | Comparison with 100 events/s |
| --- | --- | --- | --- | --- |
| Required baseline | 250 | 7.234256 | 34.557804 | Failed. |
| Supplementary scheduled | 250 | 7.112792 | 35.147943 | Below the reference threshold; completion succeeded. |

The supplementary counters report 250 ingested, acknowledged, positive labels,
and publications, with zero remaining jobs. SQLite execution accounts for
6.213 seconds of the baseline's 7.232-second profile and 6.075 seconds of the
scheduled run's 7.110-second profile. No threshold was lowered and no noisy
measurement was rerun. These native values do not establish POSIX capacity;
the Linux baseline passed its own required gate as recorded above.

## Reproduce

On POSIX, check out the recorded source, install `requirements.txt`, and run:

```shell
python -m pytest tests/test_scheduled_rules.py tests/test_pipeline.py tests/test_runtime_paths.py
python -m pytest tests/test_scheduled_throughput.py
python -m pylint coordinator.py Bluesky_interface label_publisher metrics spoiler_interface benchmarks tests
python -m pytest -m "not e2e and not performance" --cov --cov-branch --cov-report=term-missing
mkdir -p performance-results
PERFORMANCE_RESULTS_DIR=performance-results python -m pytest tests/performance -m performance -rA
python -m benchmarks.scheduled_throughput --source-commit "$(git rev-parse HEAD)" --output-directory performance-results
python -m mkdocs build --strict
python -m playwright install chromium
python -m pytest tests/e2e --browser chromium --tracing=retain-on-failure
python -m pstats performance-results/pipeline.prof
python -m pstats performance-results/scheduled_pipeline.prof
```

Keep the default tag and performance files unchanged. The controlled tests and
supplementary CLI create their own synthetic rules and temporary queues. The
dashboard's displayed top-level tag-file values do not prove a worker's loaded
schedules or a queued post's eligibility; use the recorded normalized rules
and original stored intake time.
