# Quality gates

The `Checks` workflow makes correctness, documentation, and capacity visible on
every pull request. Its stable `Required quality gate` job succeeds only when
lint, coverage-enforced tests, documentation, performance, and browser E2E all
pass; repository branch protection requires that status before merging.

## Test coverage

Unit and integration tests collect statement and branch coverage for the
application packages. The build fails below the 80% combined line/branch
threshold configured in `pyproject.toml`; HTML and XML reports are uploaded as
workflow artifacts.

Run the same gate locally:

```shell
python -m pytest -m "not e2e and not performance" \
  --cov --cov-branch --cov-report=term-missing --cov-report=html --cov-report=xml
```

Coverage is a regression guard, not a substitute for meaningful assertions.
New failure handling and delivery behavior should be tested directly.

## Throughput requirement

`config/performance.json` is the versioned source of truth for the representative
event count and minimum sustained throughput. The benchmark performs durable
post ingestion, detector handoff, durable label enqueue, publisher claim, and
publisher acknowledgement through the public interfaces. Schema creation is
excluded from timing because it is startup work.

Run the requirement locally:

```shell
python -m pytest tests/performance -m performance -rA
```

To retain machine-readable results and a profile:

```shell
mkdir -p performance-results
PERFORMANCE_RESULTS_DIR=performance-results \
  python -m pytest tests/performance -m performance -rA
python -m pstats performance-results/pipeline.prof
```

CI uploads `pipeline.json`, `pipeline.prof`, and a readable `pipeline.txt`
summary, so a failed or slowing change can be compared by function rather than
diagnosed from wall-clock time alone.
The threshold is intentionally a portable single-worker floor. Raising it or
changing the workload requires incrementing `benchmark_version` and recording
the rationale in the same pull request. Benchmark version 2 restores the real
keyword/label match for every event while retaining an all-positive workload,
so the result includes classification plus the worst-case durable label and
publisher path.

## Supplementary scheduled measurement

Run the same durable pipeline with one scheduled `spoiler` rule, no unscheduled
tags, a UTC window `[10, 20)`, and fixed intake time `15` for every event:

```shell
python -m benchmarks.scheduled_throughput --source-commit "$(git rev-parse HEAD)" \
  --output-directory performance-results
```

This uses `config/performance.json` for event count and benchmark version.
It executes real classification and requires every event to complete the
positive label and publisher path. Processing uses the current clock; the
stored intake timestamp keeps these jobs eligible after the window's end.
Schema creation and final completion-counter inspection are outside timing.

The CLI writes `scheduled_pipeline.json`, `scheduled_pipeline.prof`, and
`scheduled_pipeline.txt`. JSON includes the source commit, Python/platform,
normalized rules, rule count, fixed intake time, and observed completion
counters. Its `result.passed` compares throughput with the baseline threshold
for reference; it does not introduce a scheduled throughput requirement.
Successful completion returns zero even when that comparison is false.

CI runs it sequentially after the unchanged baseline on the same runner and
uploads both profiles in `pipeline-performance`. Supplementary execution errors
are reported in the job summary and do not change the Required quality gate.
Do not treat a failed or missing supplementary measurement as verified evidence.
See [scheduled rule evidence](scheduled-rules-evidence.md) for recorded results.

## Concurrent contention diagnostic

The versioned throughput gate executes pipeline stages sequentially and does
not establish capacity with a live reader and detector competing for one
SQLite writer. Run this separate diagnostic to exercise concurrent reader,
detector, and controlled-publisher processes using synthetic posts and new
local temporary databases:

```shell
python -m benchmarks.concurrent_sqlite --seconds 60 --rate 40 --sample-rate 10
```

`--rate` is the offered synthetic stream rate; `--sample-rate` limits posts
accepted by the reader. Omit `--sample-rate` to test uncapped intake.
It reports accepted and completed counts, peak sampled post queue depth and
age, lock conflicts, worker errors, and whether both queues drained. The
publisher skips the synthetic authors; no public labels are sent. This workload
is not the versioned throughput gate or an accuracy test. Run it on representative
hardware before a live canary, and do not infer sustainable full-feed capacity
from a short run. It removes its own temporary data when finished.

## Render documentation

Documentation source is stored under `documentation/`. CI runs MkDocs in strict
mode and uploads the rendered `site/` directory as a workflow artifact on every
pull request. After documentation changes merge to `main`, the separate
`Documentation site` workflow publishes that same strict build to
[GitHub Pages](https://cse210-team05.github.io/Bluesky-SpoilerDetection/).

```shell
python -m mkdocs build --strict
```

The controlled live-test command is covered by offline behavioral tests; it is
never invoked against public services by the quality gate.
