# Operations

## Install and run

Python 3.11 or newer is required.

```shell
python -m pip install -r requirements.txt
python coordinator.py
```

The live command connects to the configured Jetstream endpoint pool. For a
finite replay, pass a JSON Lines file:

```shell
python coordinator.py --input event.jsonl
```

For a bounded live smoke test, use `--max-events`:

```shell
python coordinator.py --max-events 100
```

## Configuration

Runtime settings live in `config/pipeline.json`. The most consequential
capacity settings are the number of post and label shards, detector workers,
publisher workers, and each worker's batch and polling values.

Changing a shard count triggers startup rectification. Stop all processes and
allow the coordinator to complete this operation; do not edit shard manifests
or move individual SQLite files manually.

The coordinator locks each configured queue base path before rectification and
holds those advisory locks until shutdown. A second coordinator sharing either
queue fails startup. Lock files are persistent: do not delete them while any
coordinator could be running, even if they appear empty. Older pipeline
versions and workers started directly do not participate in this protection;
stop them before starting a coordinator. Locking currently supports Linux and
macOS; other operating systems fail startup.

### Spoiler tags

The default detector rules are in `config/spoiler_tags.json`. The file lists
common spoiler words and phrases, such as `spoiler alert`, `plot twist`,
`dies`, `killed`, and `season finale`. A shortened version:

```json
{
  "tags": ["spoiler", "spoilers ahead", "spoiler alert", "plot twist", "dies", "killed"],
  "label_value": "spoiler",
  "version": "keyword-v2"
}
```

The list is broad on purpose. Words like `died` and `killed` also match posts
that are not about media, so expect some false positives.

| Field | Purpose | Default if omitted |
| --- | --- | --- |
| `tags` | Unscheduled keywords to match using the [classification rule](pipeline.md#classification-rule). The detector trims surrounding whitespace, drops blank tags, and removes exact duplicates while preserving order. An empty array disables unscheduled matching; eligible scheduled rules can still match. | Required |
| `label_value` | Label value stored on every positive label job, independent of the matching tag. | `spoiler` |
| `version` | Detector version stored on positive label jobs. Set it explicitly to identify the configured rules. | `keyword-v1` |

To use a separate tag file, save it as `config/custom_spoiler_tags.json` and
copy `config/pipeline.json` to `pipeline-custom.json`. Retain the other settings
and change these properties in the copy:

| Pipeline property | Value |
| --- | --- |
| `detectors.tag_config` | `config/custom_spoiler_tags.json` |
| `metrics.tag_config` | `config/custom_spoiler_tags.json` (when metrics are enabled) |

Point both properties at the same file when metrics are enabled. Run from the
repository root and select the custom pipeline configuration:

```shell
python coordinator.py --config pipeline-custom.json
```

Relative tag-file paths in the pipeline configuration resolve from the
repository root, even when the pipeline file is elsewhere. Absolute tag-file
paths are also supported.

The dashboard's tags, label value, and detector version are configuration-file
values. Metrics converts tags to strings without trimming, removing blanks, or
deduplicating them. If `version` is omitted, metrics displays `unknown`, while
the detector defaults to `keyword-v1`; both default `label_value` to `spoiler`.
Detector rules are loaded once at worker startup. The gateway re-reads the
file on each snapshot refresh, normally about every 0.5 seconds, and the browser
polls once per second. A failed refresh retains the last good snapshot. Thus
the dashboard values cannot confirm the rules already loaded by a worker or a
queued post's eligibility. The displayed tags come only from top-level `tags`;
the dashboard does not display `scheduled_rules` or their current eligibility.

### Scheduled rule configuration

The coordinator and detector workers validate tag files through the public
`spoiler_interface.rules.load_rules()` parser. Invalid schedules are rejected
before queues are prepared, including dry-run starts. The detector evaluates
scheduled windows for each post using the intake-time policy below. Window
transitions are automatic; editing the saved file still requires a restart.

The tag-file format accepts an optional `scheduled_rules` array. Omitting
it or using an empty array means no scheduled rules. The existing top-level
`tags`, `label_value`, and `version` keep their current behavior and defaults.
Top-level tags remain unscheduled, and every positive result uses the file's
`label_value`. Scheduled matches also use that same label value.

Each scheduled rule must contain exactly these three fields; missing or unknown
fields are invalid:

| Field | Required value |
| --- | --- |
| `tags` | Non-empty array of keyword strings. Trim surrounding whitespace, drop blanks, and remove exact duplicates while preserving order. At least one keyword must remain. |
| `starts_at` | Timezone-aware start timestamp in the format below. |
| `ends_at` | Timezone-aware end timestamp in the format below, strictly later than `starts_at` after UTC conversion. |

Timestamps use whole-second RFC 3339: `YYYY-MM-DDTHH:MM:SS` followed by `Z`
or a numeric offset `±HH:MM`, such as `-08:00`. Use an uppercase `T` separator
and uppercase `Z` for UTC. Missing timezone information, fractional seconds,
leap seconds, and invalid dates or offsets are rejected. Normalize both times
to UTC; the resulting dates must be within UTC years 0001–9999. The parser
stores boundaries as integer UTC Unix seconds, preserving distinct
whole-second boundaries throughout this range. Validation errors name the rule
index and offending field, such as `scheduled_rules[0].starts_at`.

For example, a custom tag file can define these rules. Their eligibility
policy is described below. The repository's default `config/spoiler_tags.json`
stays as shown above.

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

The example's `2026-12-10T18:00:00-08:00` start is the same instant as
`2026-12-11T02:00:00Z`; its end normalizes to `2026-12-25T02:00:00Z`.
To match only within scheduled windows, keep the required top-level `tags`
array and set it to `[]` in the custom file.

### Scheduled evaluation time

Scheduled classification uses `PostJob.received_at` as `evaluation_time`.
This is the Unix timestamp captured at first intake and stored with the post
job. The policy applies to both live Jetstream and JSON Lines replay. A newly
accepted replay job uses its replay intake time, regardless of the post's
`createdAt` or Jetstream `time_us`. The post's `createdAt` remains metadata;
Jetstream `time_us` retains its cursor and source-lag purposes.

The timestamp handoff is implemented: queued `SpoilerItem` values carry the
stored `received_at` as `evaluation_time`, and `isSpoiler()` forwards it to the
detector. Unscheduled inputs retain two-argument construction and may omit the
time. A detector with schedules requires a finite integer or float timestamp;
missing times, booleans, non-numeric values, and non-finite floats are rejected,
even if the text also matches an unscheduled tag. Classification never replaces
the supplied time with the current clock.

A rule is eligible when `starts_at <= evaluation_time < ends_at`, after
UTC normalization: the start is inclusive and the end is exclusive. Eligibility
allows ordinary keyword matching; a post still needs a matching keyword to
produce a positive result. Existing unscheduled tags stay active. Matches follow
configuration order: unscheduled tags first, then eligible scheduled rules and
their tags. Exact duplicate matches are removed. Overlapping rules still
produce one decision and use the same label value. The post URI, CID, and label
value determine label identity; a rule's window or matching keyword does not
create a separate logical label job.

Queue residence, retries, and expired-lease redelivery retain the first stored
`received_at`. Processing time must not replace it. Duplicate insertion of the
same job keeps its first stored timestamp. Events at or below the stored stream
cursor are skipped and create no new work, while already queued jobs keep their
original intake context.

For the example window above, the UTC start is `2026-12-11T02:00:00Z` and the
UTC end is `2026-12-25T02:00:00Z`:

| Scenario | Scheduled-rule eligibility |
| --- | --- |
| Received at `2026-12-11T01:59:59Z`, processed after the start | Ineligible: intake was before the window. |
| Received at `2026-12-11T02:00:00Z`, processed or retried after the end | Eligible: intake was inside the window, including its start. |
| Received at `2026-12-25T01:59:59Z`, processed after the end | Eligible: intake was still before the end. |
| Received at `2026-12-25T02:00:00Z` | Ineligible: intake was at the exclusive end. |
| Received at `2026-12-25T02:00:01Z` | Ineligible: intake was after the window. |
| A previously unseen event with old `createdAt` and `time_us` values is accepted by replay inside the window | Eligible: fresh replay intake determines eligibility. |
| The same replay event arrives again at or below the saved cursor | Skipped: no new job or replacement intake timestamp. |

Retain the saved tag file across coordinator and worker restarts. Workers
load it once at startup and compile all keyword patterns once. They evaluate
windows for each item, so newly received posts reflect window transitions
automatically. File edits still use the stop, edit, restart procedure below.
Keep the file unchanged while draining
work whose results must remain reproducible; timestamp preservation alone does
not preserve decisions if the rules change.

The existing timestamp persistence and shard-rectification paths in
`Bluesky_interface/post_fetcher_interface.py` already preserve `received_at`.
This implementation needs no database migration. Schedules control detection
eligibility; they do not expire or retract labels already published. Publisher
retries use the durable label job and do not evaluate schedules again.

### Applying rule changes and recording configuration

Workers load rules at startup. Apply rule changes with a coordinator restart:

1. Stop the coordinator with `Ctrl-C` and wait for it and all child processes
   to exit.
2. Edit the tag file selected by `detectors.tag_config`. If metrics are enabled,
   keep `metrics.tag_config` pointing at the same file.
3. Record the selected pipeline and tag-file paths and the normalized detector
   configuration for verification: the ordered `tags` after trimming, dropping
   blanks, and removing exact duplicates, plus the effective `label_value` and
   `version`, including defaults described above. For each scheduled rule,
   record its normalized ordered tags and integer UTC start/end seconds in
   configuration order. Retain this record with the
   verification results.
4. Start the coordinator again with the same pipeline configuration. For the
   custom configuration above, use
   `python coordinator.py --config pipeline-custom.json`.

Keep the tag file unchanged from recording its configuration through the end
of verification so every worker loads the same rules. Window transitions use
the saved rules without reloading the file. Hot reload of file edits remains
separate work; a dashboard refresh does not reload workers.

## Post-queue contention

The reader, detector claims, and completion acknowledgements share each post
shard's SQLite writer lock. A temporary busy or locked error while claiming is
reported and retried by the detector without treating an unclaimed post as a
classification failure. A completion acknowledgement retries a temporary
post-queue lock once; if it still cannot obtain the lock, the worker reports an
error and leaves the lease for redelivery. Deterministic label identity and the
existing acknowledgement fence protect that redelivery. Persistent contention
can still cause backlog or worker failure, so monitor queue age, source lag,
retries, and the service journal; retries do not establish sufficient capacity.
Lease creation and expiry checks use the time after acquiring the write lock.

## Optional live intake sampling

For a capacity-limited demo, set `reader.max_posts_per_second` to a finite
positive number in the pipeline configuration (for example, `10`). Omit it for
uncapped intake. This is a live Jetstream setting; it is rejected for replay.
The reader accepts at most one eligible post per configured interval, beginning
with the first eligible post. Other eligible posts arriving before the next slot
are intentionally skipped before queueing; they are not delayed or guaranteed
to be processed later. This time-based sample is not random and is not a claim
about all posts. Existing author filters, if configured, apply first.

The reader continues consuming Jetstream and batches cursor checkpoints for
skipped events. A crash before a filtered checkpoint can replay those events;
after restart, a previously skipped event may be accepted. Accepted post
insertion and cursor advancement remain one transaction. Sampling state is
in-memory and starts fresh on reader restart. The dashboard's received event
count and accepted-post count describe different populations: their difference
also includes non-post and author-filtered events, so it is not a precise count
of sampled-out posts. The dashboard does not currently display a separate
sampling counter.

Use the cap to keep this demo's work rate within observed capacity, not to
assert full-feed capacity or complete coverage. The publisher's mode and author
scope are separate settings; if unrestricted publication is enabled, matching
sampled posts from any author can receive real labels. Monitor source lag,
queues, retries, dead jobs, and disk; lower the cap or restore author filtering
if the pipeline cannot keep up. The initial demo target is 10 posts/second and
must be verified by a controlled canary on the actual VM.

## Dashboard and health

The coordinator serves the dashboard and JSON metrics from the same loopback
origin, by default at <http://127.0.0.1:8765/>. The gateway intentionally
rejects non-loopback binds. `/health` reports gateway readiness and `/metrics`
returns the last completed aggregate snapshot.

An **Up to date** stream has an active connection and a recent source cursor.
**Catching up** means events are flowing but their source timestamps lag wall
clock time. A low rate while up to date can simply mean low incoming demand.
Rising queue age or depth means a downstream stage is not keeping pace.

The dashboard separates classifier throughput from spoiler prevalence.
**Detector throughput** counts every positive and negative classification
completed per second, while **Positive labels** counts only posts matching a
configured tag. Use detector throughput—not positive-label production—to assess
processing capacity and compare it with ingestion and queue age.

Worker latency is completion-based rather than claim-based. Detector traversal
measures reader acceptance through durable classification, and publisher
traversal measures reader acceptance through publication acknowledgement. This
includes queue residence, processing, asynchronous persistence, and retries.
SQLite claim time remains separate so lock contention can be diagnosed without
mistaking it for front-to-back latency.

Use `Ctrl-C` for coordinated shutdown. A finite replay exits automatically
after the reader reaches EOF and both queues drain.


### Recent spoilers

The dashboard provides two tabs: **Performance** and **Stats for Nerds**.
The Performance tab displays pipeline metrics, while Stats for Nerds displays
a rolling list of the 50 most recently acknowledged spoiler publications,
ordered newest first.

Each entry includes the original post text, label value, and publication
timestamp. Pending, leased, and failed label jobs are not included until
publication is successfully acknowledged. Older publications without stored
post text are omitted.

The list refreshes automatically with the metrics snapshot. Recent spoiler
history persists across coordinator restarts and label shard rectification.
The history is bounded independently of the published-label records used
for publication idempotency.

Recent spoiler messages are served through the local `/metrics` endpoint.
They are not included in the static documentation site.
## Live label publishing

For access, a safe one-post replay, verification, and correction, see the
[Ozone operator runbook](ozone/ozone-operator-runbook.md).

A controlled real-service test is recorded in [Ozone publication evidence](ozone/ozone-publication-evidence.md).

To verify automatic labeling from live Jetstream with controlled posts, follow
the [automatic labeling verification](deployment/deployment-automatic-labeling-verification.md)
procedure and record the observations described there.

Publishers default to `publishers.mode: "dry-run"`: they print and acknowledge
simulated labels without contacting Bluesky. `"controlled"` publishes only for
approved authors; `"unrestricted"` deliberately permits live publication for
any author. The hosted labeler is described in [MVP spoiler label](spoiler-label.md).

### How a label is published

Each publisher logs in to the **authorized moderator account's own PDS** with
`com.atproto.server.createSession` and sends
`tools.ozone.moderation.emitEvent` to that PDS with the header
`atproto-proxy: <labeler_did>#atproto_labeler`, so the PDS forwards the call
to Ozone with a service-auth token ([XRPC service proxying](https://atproto.com/specs/xrpc)).
The account must be an Ozone team member with the **moderator** role;
Ozone rejects label events from triage members. The event is a
`modEventLabel` with `createLabelVals: ["spoiler"]` on a
`com.atproto.repo.strongRef` subject (post URI and CID), and `externalId`
is the deterministic label job ID.

### Configuration

Add a `live` block and select `"controlled"` or `"unrestricted"`. Only
non-secret values belong in this file:

```json
"publishers": {
  "workers": 1,
  "mode": "controlled",
  "author_dids": ["did:plc:<approved-test-account>"],
  "lease_seconds": 60,
  "max_attempts": 8,
  "retry_base_seconds": 5,
  "retry_max_seconds": 300,
  "live": {
    "pds_url": "https://<moderator-account-pds>",
    "labeler_did": "did:plc:<ozone-service-did>",
    "service_id": "atproto_labeler",
    "request_timeout_seconds": 10,
    "batch_size": 1,
    "max_workers": 1,
    "login_min_interval_seconds": 60,
    "mod_tool_name": "bluesky-spoiler-detection"
  }
}
```

Credentials come only from the environment of the coordinator process and
are inherited by publishers. Never put them in configuration files, command
lines, or logs. Use an [app password](https://atproto.com/specs/xrpc), not
the account password:

| Variable | Value |
| --- | --- |
| `SPOILER_LABELER_IDENTIFIER` | Handle or DID of the authorized moderator account |
| `SPOILER_LABELER_APP_PASSWORD` | App password of that account |

Before starting any process, the coordinator rejects:

- a missing `live` block, a placeholder or non-`did:plc`/`did:web` labeler DID,
  or a PDS URL that is not an HTTPS origin without credentials, a path, query,
  or fragment;
- a label value in `config/spoiler_tags.json` that does not match `^[a-z-]+$`
  or exceeds 128 bytes;
- more publishers than `live.max_workers` (default 1). Every publisher logs in
  separately and `createSession` is rate-limited per account, so live mode
  uses a small pool. Because each label shard needs a publisher, also lower
  `databases.label_shards`; startup rectification moves the backlog;
- `live.batch_size` x worst-case publish time not shorter than
  `lease_seconds`. One publish can take up to four requests (emit, refresh,
  re-login, resend), each bounded by `request_timeout_seconds`. With the
  defaults, 1 x 4 x 10 s = 40 s fits a 60 s lease;
- missing credential variables (only their names are printed).

### Labeling scope

`publishers.mode` is `dry-run` by default. Select `controlled` with a
non-empty `publishers.author_dids` array of approved `did:plc` or `did:web`
authors, or select `unrestricted` explicitly to label matching posts from any
author. Controlled mode validates the post AT URI and CID shape and checks its author at the
publisher, including for jobs already queued or created by replay. Missing or
malformed identities are skipped. Invalid, empty, missing, or conflicting
settings fail startup; old `dry_run: false` and `allow_public_labeling` settings
must be replaced with an explicit mode. Existing `dry_run: true` remains safe
when no mode is specified. Do not combine the old and new settings.

A skip removes the claimed job without a publication acknowledgement, a
published-label record, recent spoiler history, or publish/traversal metrics.
The worker logs aggregate `controlled_skipped` counts per batch; these counts
are not persisted. A later replay may enqueue the same job again, and can
publish it if the author is then approved. Queue depth counts active jobs;
therefore skipped jobs do not leave a phantom backlog. This read performs a
row count, a simple tradeoff that may cost more on very large queues.

`reader.author_dids` remains an independent optional ingestion filter. Omit it
to ingest and classify posts from all authors in controlled mode. When set,
the reader drops other authors before queueing. It batches checkpoints for
discarded events at roughly half-second intervals while events arrive, and
flushes on clean shutdown or reconnect. An accepted post and its cursor are
still committed together immediately. A crash can replay discarded events
since the last checkpoint, and stream event totals can temporarily lag.
This filter also applies to replay. Jetstream's legacy subscription does not
provide the author filter required here, so the reader filters locally.

### Failure handling

The HTTP client does not follow redirects, so it never forwards a session
credential to a redirected URL. Configure the account's actual HTTPS PDS origin;
redirect responses are handled as failures rather than followed.

Errors are matched by the XRPC `error` name first and the HTTP status second;
message text is never used for classification.

| Response | Queue effect |
| --- | --- |
| 2xx | Acknowledge |
| 3xx redirect | Publisher halt, exit code 78; do not follow the redirect |
| `DuplicateExternalId` | Already published by an earlier attempt whose response was lost: acknowledge |
| `ExpiredToken` | Refresh the session once and resend |
| 429 | Defer the batch after `Retry-After` (capped at `retry_max_seconds`) **without** spending attempts; the worker pauses |
| Timeout, connection error, 500/502/503/504 | Retry with exponential backoff from `retry_base_seconds` to `retry_max_seconds`; dead-letter after `max_attempts` |
| `SubjectHasAction`, 501, other 4xx | Dead-letter immediately; the reason is stored in `last_error` |
| 401, 403, 404, rejected login | Publisher halt, exit code 78 |
| 429 on `createSession` | Publisher halt, exit code 79 |

A halted publisher releases its claimed jobs without spending attempts. The
coordinator stops **only** the publisher group and does not restart it, so a
credential problem cannot loop logins. The reader and detectors keep running
and positive results accumulate durably in the label queue. The dashboard
shows a **Label publishing is stopped** banner with the component, exit code,
and reason, and the publisher's stderr contains the redacted service error.
Fix the configuration, then restart the coordinator to resume publishing the
backlog. A finite replay in this state exits with the halt code once detection
has drained.

Logins are additionally spaced by `live.login_min_interval_seconds`: if a
session must be re-established sooner, the job is retried after the interval
instead of calling `createSession` again.

### Correct an incorrect label in Ozone

An authorized moderator can remove a label through the Ozone web interface:

1. Sign in to the Ozone service and find the affected post by its Bluesky URL
   or AT URI. Confirm the subject and its currently applied label.
2. Open **Take Action**, choose **Label**, and deselect the active `spoiler`
   chip so it is no longer highlighted. Add a reason for the action if useful.
3. Submit the action and confirm the moderation history reports `spoiler` as
   removed. The action affects only the selected subject.
4. Verify the service's `com.atproto.label.queryLabels` response for that post
   and labeler DID. The tested Ozone service returned a `spoiler` record with
   `neg: true`; a returned label record is therefore not necessarily active.
5. Check the post from a subscribed Bluesky account with a warning preference.
   Refresh or reopen the feed and allow time for the correction to propagate.

The controlled correction and its observed subscriber result are recorded in
[Ozone publication evidence](ozone/ozone-publication-evidence.md). This is an Ozone
UI workflow; the publisher does not provide a correction command. Label
removal does not erase the pipeline's published-job idempotency history.

### Idempotency

The label job ID is `sha256(post URI, CID, label value)`. It routes the job to
its shard, deduplicates the label queue, is recorded in published-label
history after acknowledgement, and is sent as Ozone's `externalId`. Ozone
rejects a second label event with the same `externalId` for the same subject
with `DuplicateExternalId`, which the publisher treats as success.

Ozone stores labels with an upsert on `(src, uri, cid, val)`. If an identical
label is ever re-emitted (for example through the Ozone UI, or by a racing
request that bypassed the `externalId` check), there is still a single label,
but it receives a **new id, `cts` timestamp, and signature** and is
re-broadcast to subscribers. This behaviour comes from Ozone's implementation
rather than a protocol guarantee; see the
[label specification](https://atproto.com/specs/label) for how `cts`
resolves conflicting labels.

The publisher defers a claimed job when its configured worst-case publication
budget would outlive the lease. This reduces overlapping sends but does not
replace service-side idempotency. Each claim also has a fresh token. The queue
rejects acknowledgement, retry, and dead-letter operations from an expired or
replaced claim, including a replacement using the same worker ID. A token is
independent of the attempt count, because some retries refund that count.

The claim-token column is added automatically to existing label databases.
Before upgrading, stop the coordinator and all older workers; do not mix old
and new worker code against the same queue. Existing leased jobs without a
token remain leased until they expire, or are reset to pending during shard
rectification. The next claim gets a fresh token. Read-only metrics adapters do
not perform this migration. Do not delete queue databases to perform an upgrade.
