# Repository Agent Guide

This file is the maintained handoff for coding agents and developers working in
this repository. It applies to the entire repository. Update it in the same pull
request whenever commands, architecture, data contracts, quality gates, or
operational assumptions change.

## Read First

Before making changes, read the files relevant to the task:

- `README.md` for setup and the supported runtime path.
- `architecture.md` for component boundaries and delivery guarantees.
- `CONTRIBUTING.md` for commit, pull-request, and validation requirements.
- `documentation/operations.md` for runtime and dashboard semantics.
- `documentation/quality-gates.md` for coverage and performance requirements.
- `config/pipeline.json` and `config/performance.json` for versioned runtime and
  benchmark settings.

Do not assume that generated files, local databases, or an old feature branch
are authoritative. Use the active configuration and public interfaces.

## System Shape

The supported flow is:

```text
Jetstream reader
  -> durable sharded post queue
  -> detector workers
  -> durable sharded label queue
  -> publisher workers
```

`coordinator.py` is the operational entry point. It validates configuration,
rectifies shard layouts, starts child processes, supervises restarts, serves the
local dashboard, and coordinates shutdown.

Component ownership is strict:

- `Bluesky_interface/` owns Jetstream parsing, the durable cursor, stream health,
  post queue schemas, and post queue sharding.
- `spoiler_interface/` owns detector handoff, label queue schemas, label queue
  sharding, durable positive-result persistence, and recent spoiler history.
- `spoiler_interface/rules.py` owns the public tag-file parser and immutable
  normalized rules shared by the coordinator and detector workers.
- `spoiler_interface/spoiler_core/spoiler_detector.py` owns pure classification
  and the thin detector worker loop.
- `label_publisher/` owns label publication and publisher acknowledgements.
  `publisher.py` maps client failure classes (`errors.py`) onto label-queue
  operations; `ozone_client.py` is the live Ozone XRPC client behind the
  `LabelClient` protocol. `DryRunLabelClient` remains the default.
- `metrics/` owns read-only aggregate snapshots and the loopback HTTP gateway.
- `docs/` contains the local live-dashboard assets. It is not the MkDocs source.
- `documentation/` contains the MkDocs project documentation.
- `benchmarks/` contains the versioned end-to-end throughput workload.

Do not issue SQL from consumers that do not own the corresponding schema. Add
behavior to the owning interface and exercise it through that public API.

## Delivery and Data Invariants

- Queue delivery is at least once.
- Post and label job IDs are deterministic. Preserve their identity inputs.
- A positive detection must be inserted durably into the label queue before its
  source post is acknowledged. Reversing that order can lose labels.
- Publisher dry run is the default when `publishers.dry_run` is omitted; only
  an explicit boolean `false` enables live publication.
- A publication is acknowledged only after the publishing client succeeds.
  Ozone's `DuplicateExternalId` counts as success because the label job ID is
  sent as `externalId`.
- Publication failures follow the table in `documentation/operations.md`:
  rate limits and publisher halts release jobs without spending attempts
  (`LabelQueue.retry(count_attempt=False)`), transient errors back off and
  dead-letter at `max_attempts`, and permanent rejections use
  `LabelQueue.dead_letter()`. Match XRPC errors by `error` name, never by
  message text.
- A publisher halt (exit 78 rejected, 79 login rate limited) stops only the
  publisher group, without restarts; the reader and detectors keep buffering
  into the label queue. Do not make halted publishers restart or re-login in
  a loop.
- Live publishing keeps `live.batch_size` x worst-case publish time inside
  `lease_seconds` to reduce the risk of overlapping publication attempts.
- Label queue acknowledgement, retry, and dead-letter operations require the
  `claim_token` returned with the claimed job and reject expired or replaced
  leases. Each claim receives a fresh token even when an attempt is refunded;
  callers must forward the original token rather than fetching a newer one.
- Retries and expired leases must not create a second logical job.
- `PostQueue.acknowledge` and `PostQueue.retry` require the `attempt_count`
  captured in `ClaimedPost`. They reject expired or replaced claims, including
  reclaim under the same worker ID. The handoff adapter forwards that captured
  count; callers must not fetch a newer count when completing older work.
- Stream cursor advancement and accepted post insertion are one transaction.
- `reader.author_dids`, when set, restricts accepted post creates to those
  DIDs; dropped events still advance the cursor. The coordinator refuses live
  publishing from live Jetstream unless `reader.author_dids` is non-empty or
  `publishers.allow_public_labeling` is `true`. Keep `config/pipeline.json`
  dry-run with neither value; live settings belong in a temporary config.
- The post URI, CID, and label value form the label publication identity.
- Original post text follows positive detections into the label queue.
  Recent spoiler history includes only acknowledged publications and retains
  the latest 50 messages per shard. History retention must not remove
  published-label idempotency records.
- SQLite databases must be on local disk, not a network filesystem.
- Queue instances are process-local and retain idle WAL anchors to avoid
  checkpointing on every operation. Operation connections use `FULL`
  synchronization. Close queues and sharded facades before rectifying their
  paths; read-only `migrate=False` adapters do not open anchors. Construct fresh
  queue instances in child processes instead of passing live connections.
- Configured shard counts are authoritative. Startup rectification must preserve
  active/dead jobs, counters, metric buckets, stream state, cursors,
  recent spoiler history, and published-label idempotency history before
  switching manifests.
- Schema changes must migrate existing databases and remain compatible with
  rectification from an older generation. Metrics readers use `migrate=False`
  and must never perform schema writes.
- The label claim-token migration must preserve existing jobs, counters, and
  publication history. Stop older workers before upgrading. Legacy leases
  without a token remain leased until expiry or startup rectification; a new
  claim receives a fresh token.
- The publisher accepts only an HTTPS PDS origin without credentials or a path,
  query, or fragment, and does not follow HTTP redirects.
- Labeler credentials come only from `SPOILER_LABELER_IDENTIFIER` and
  `SPOILER_LABELER_APP_PASSWORD`. Never commit, log, or pass them on command
  lines; error text from the service is redacted before it is printed or
  stored in `last_error`.
- Treat files under `data/` as user/runtime state. Never delete or rewrite them
  as part of a code change or test.

## Classification and Performance Semantics

The keyword detector performs case-insensitive whole-word matching against
`config/spoiler_tags.json`. Do not add an unconditional result or another
shortcut around classification for benchmarks or demos.

Workers load rules at startup. Stop the coordinator before editing the tag
configuration, then restart it. Keep that file unchanged during verification
and record the normalized detector configuration with the results. Dashboard
configuration-file values do not confirm a worker's loaded rules or a queued
post's eligibility. The dashboard displays top-level `tags`, not scheduled
windows or their eligibility.

`DESIGN.md` is the source of truth for the incremental scheduled detection
implementation. The optional `scheduled_rules` tag-file contract is
documented in `documentation/operations.md`: each rule has exactly `tags`,
`starts_at`, and `ends_at`, with non-empty normalized keyword strings and
whole-second RFC 3339 times that normalize within UTC years 0001–9999.
`load_rules(path)` returns immutable `DetectorRules` containing ordered
`ScheduledRule` values. It normalizes boundaries to integer UTC Unix seconds
and names the rule index and field in validation errors. The coordinator
resolves `detectors.tag_config` from the repository root and validates through this
parser before queue rectification or child startup, including dry-run mode.
Detector workers validate before opening queues. Unscheduled tags are always
eligible; scheduled tags are eligible when `starts_at <= evaluation_time <
ends_at`. Workers compile patterns once and evaluate windows for each item, so
transitions apply automatically without a restart. Keep the default tag file
unchanged while implementing this plan.

`SpoilerItem` carries `evaluation_time: float | None = None`. The worker adapter
copies it from the claimed post's stored `received_at`, and `isSpoiler()`
forwards that value to `detector.detect(..., evaluation_time=...)`. Preserve
two-argument `SpoilerItem(id, text)` construction for unscheduled inputs.
Unscheduled-only matching accepts the optional keyword argument without using
it. Detectors with schedules require a finite integer or float timestamp and
reject missing times, booleans, non-numeric values, and non-finite floats, even
when the text matches an unscheduled tag.
Classification never substitutes the current clock.

The evaluation-time policy uses the first stored `PostJob.received_at`
for live and replayed posts. Fresh replay jobs use replay intake time; events
at or below the saved stream cursor create no new work. Queue residence,
duplicate insertion, retries, expired leases, restarts, and shard rectification
must preserve that timestamp. Workers load saved rules once and evaluate
windows per item. Keep rules unchanged while draining reproducible work; file
edits still require a restart. Reuse the existing post timestamp persistence
without a database migration. Publisher retries consume the existing durable
label job without reevaluating schedules. Window expiry does not retract
published labels or alter the identity formed by post URI, CID, and label value.

Keep these metrics distinct:

- **Ingestion rate**: posts accepted from Jetstream per second.
- **Detector throughput**: all positive and negative classifications completed
  per second. This is the detector capacity signal.
- **Positive-label rate**: posts matching a configured spoiler tag per second.
  This is an output/prevalence signal, not processing capacity.
- **Publish rate**: labels acknowledged by the publisher per second.
- **Detector traversal**: reader acceptance through durable classification.
- **Publisher traversal**: reader acceptance through publication
  acknowledgement. This is the positive path's front-to-back latency.
- **DB claim time**: SQLite lock plus claim-query time. Keep it separate from
  traversal latency.

The original reader-acceptance timestamp must follow positive jobs into the
label queue so publisher traversal includes queue residence, processing,
asynchronous persistence, retries, and final acknowledgement.

`config/performance.json` is the source of truth for the throughput gate. The
benchmark uses real classification and an all-positive workload so every event
exercises the durable label and publisher path. If the workload or threshold
changes, increment `benchmark_version` and document the rationale. Do not lower
the threshold merely to make a noisy run pass; inspect the uploaded JSON and
profile, then rerun once only when the code path is unchanged and runner noise
is supported by evidence.

`benchmarks.scheduled_throughput` collects supplementary evidence using the
same public durable benchmark with a real scheduled detector and fixed intake
time. Default benchmark inputs remain unchanged. The CLI records normalized
rules, source commit, runtime, completion counters, JSON, and profile output;
its threshold comparison is informational. CI runs it after the baseline on
the same runner and uploads both in `pipeline-performance`. Supplementary
errors appear in the job summary; they do not alter the Required quality gate.
Record failed or absent measurements as unverified, never as successful runs.
Use temporary queues and keep `config/performance.json` unchanged.

## Health and Dashboard Semantics

- Source lag comes from Jetstream event timestamps, not queue depth.
- Empty queues mean no downstream backlog. They do not prove source freshness.
- Queue depth and oldest active-job age indicate downstream pressure.
- The live metrics dashboard is loopback-only and served by the coordinator.
  Do not publish runtime data or database contents to GitHub Pages.
- The public GitHub Pages site contains only rendered MkDocs documentation.
- The Performance tab displays pipeline metrics. The Stats for Nerds tab
  displays up to 50 recently acknowledged spoiler messages, newest first.
- Recent spoiler history is exposed through the label queue's public
  `recent_spoilers()` API and included in the read-only metrics snapshot.
  Older publications without stored post text are omitted.
- The coordinator writes supervision state to `supervision.status_file`
  (default `data/supervisor-status.json`). The gateway exposes only whitelisted
  fields as `snapshot.supervision`, and the dashboard shows a banner when
  publishers are halted.

When dashboard JavaScript or CSS changes, increment its cache-busting query
version in `docs/index.html` and update the corresponding test assertion.

## Development Commands

Python 3.11 or newer is required. Install all development dependencies with:

```shell
python -m pip install -r requirements.txt
```

Run the complete local gate before opening or updating a pull request:

```shell
python -m pylint coordinator.py Bluesky_interface label_publisher metrics spoiler_interface benchmarks tests
python -m pytest -m "not e2e and not performance" --cov --cov-branch --cov-report=term-missing
python -m pytest tests/performance -m performance -rA
python -m mkdocs build --strict
python -m playwright install chromium
python -m pytest tests/e2e --browser chromium --tracing=retain-on-failure
```

The combined statement/branch coverage gate is 80%. Add behavioral assertions,
not exclusions or superficial execution, when coverage drops.

Bounded coordinator verification uses `tests/process_harness.py` on POSIX. It
owns the coordinator and descendants in a process group, uses temporary queues
and file-backed logs, and verifies cleanup after failures. These subprocess
checks skip on Windows; run them on POSIX for evidence. A native Windows
subprocess harness must own its descendants with a Job Object.

The scheduled restart check in `tests/test_runtime_paths.py` uses
`tests/scheduled_runtime_fixture.py` only inside `owned_process()`. The fixture
wraps the existing coordinator/worker entry points, reads a temporary clock
file in each child, and can hold a selected synthetic post before calling the
real classifier. It never substitutes a classification result. Monotonic
readiness and cleanup deadlines stay real; schedule boundaries advance through
the clock file after all first-run descendants stop. Queues, rules, probes,
logs, and supervision state stay under the test's temporary directory.
This is a test fixture, not an alternative production startup command.

On POSIX, `python tests/jetstream_smoke.py --commit <source-commit> --timeout 60`
runs a temporary two-shard, dry-run public Jetstream check. It limits intake to
100 messages, owns subprocess cleanup, and prints aggregate evidence only. A
timeout, no accepted posts, or incomplete acknowledgement is unverified.

`python tests/label_query.py --service-url <ozone-origin> --labeler-did <did>
--positive <post> --negative <post>` is a read-only US-02 evidence helper. It
resolves each post's current URI/CID with public `getRecord`, queries public
`queryLabels`, and prints dated JSON. It sends no credentials and writes
nothing; a deleted post or failed lookup is an error, not "no label".

Useful runtime commands:

```shell
python coordinator.py
python coordinator.py --input event.jsonl
python coordinator.py --max-events 100
```

Live publishing (`publishers.dry_run: false`) additionally requires a
`publishers.live` block and the two credential environment variables; see
`documentation/operations.md`. Tests must use an injected transport and
never contact a real labeler.

## Files and Generated Output

- Do not commit `data/`, `site/`, `coverage-html/`, `coverage.xml`,
  `.coverage`, `performance-results/`, or Playwright traces.
- Do not hand-edit `site/`; it is generated by `mkdocs build`.
- Do not open `docs/index.html` directly and expect live values; the coordinator
  serves it and `/metrics` from the same origin.
- Pull-request documentation is reviewed through branch-relative Markdown.
  Merged `main` documentation is deployed by
  `.github/workflows/documentation.yml` to GitHub Pages.

## Change and Review Workflow

- Preserve unrelated working-tree changes.
- Keep changes focused and include tests proportional to failure risk.
- Use Conventional Commits, for example:
  `fix(metrics): distinguish output from detector throughput`.
- Use the same conventional format for pull-request titles.
- In the PR body, include summary, rationale, validation commands/results, and
  any migration or benchmark-version implications.
- Never bypass or weaken the stable `Required quality gate`. It aggregates lint,
  Python 3.11/3.13 coverage tests, strict docs, throughput, and Chromium E2E.
- Add active pull requests to the public project board and place them in
  `In review`; move them to `Done` only after merge.

## Keeping This Guide Current

Update `AGENTS.md` whenever a change affects any of the following:

- component or schema ownership;
- queue delivery, ordering, or idempotency guarantees;
- configuration paths or supported startup commands;
- metric definitions or dashboard labels;
- coverage, performance, documentation, or branch-protection gates;
- generated artifacts, deployment behavior, or required PR metadata.

If code and this guide disagree, treat that as a documentation defect and fix
both in the same pull request.
