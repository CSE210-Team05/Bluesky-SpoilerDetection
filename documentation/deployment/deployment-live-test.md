# Controlled live pipeline test

This guide explains how the team tested the **already deployed** pipeline. It
is separate from [deploying a release](deployment-pipeline.md): running the
test does not install code or restart the service.

The command creates two public posts using team-controlled accounts and may
publish a real label. Coordinate with the team before running it. The
[December 8 result](#observed-automated-run-2026-12-08) is a historical
observation, not evidence that the VM or labeler is available now.

## What the test checks

| Check | Expected observation | Why it matters |
| --- | --- | --- |
| Approved author, matching text | An active `spoiler` label matches the original post URI and CID and the pipeline records an acknowledgement | Exercises the live path from Jetstream through detection and publication |
| Unapproved author, matching text | No active label during a healthy, bounded observation | Checks that the deployed reader excludes that author |
| Subscriber view | A subscribed client shows a warning | Confirms the user-facing result; an operator checks it separately |

The reader discards the unapproved post before it reaches the publisher, so the
live negative does **not** independently test the publisher's author guard.
Isolated automated tests cover that boundary. A bounded negative observation
does not guarantee that a label can never appear later. A failed lookup,
unhealthy telemetry, missing event, or timeout is inconclusive, not a successful
negative.

Both test posts contain a configured tag, so the automated run never sends
the detector a nonmatching post. Offline tests in
`tests/test_automatic_labeling.py` cover that case with a simulated Ozone
service. To check it against the running deployment, use the
[optional live detector negative](#optional-live-detector-negative) below.

The automated test checks only the deployed service. It cannot check a commit
before it is deployed, because it reads the systemd service's process and
configuration. Both gaps are recorded on the [roadmap](../roadmap.md).

## Automated controlled live test

The explicit `spoiler-live-test` command creates **two public posts** on the
existing controlled deployment. It does not start or reconfigure the pipeline.
It prompts for each test author's app password without echoing it. Never use the
pipeline service's labeler credentials as author credentials. Run the command
only when the team has agreed to create the posts and observe the running VM.

Use a checkout of this repository on the VM with the package installed in a
Python 3.11+ environment; `pyproject.toml` installs `live_verification.py` as
the `spoiler-live-test` command. The operator needs read access to the deployed config,
service process metadata, and loopback metrics. The running deployment must
use the configured systemd service and an unchanged, root-owned release. Confirm
the deployed release and both allowlists before the run. Do not put app
passwords on the command line or in chat.

```shell
spoiler-live-test \
  --approved spoilerer210.bsky.social \
  --unapproved YOUR_OTHER_CONTROLLED_ACCOUNT \
  --label-service https://YOUR_OZONE_ORIGIN \
  --report "$HOME/live-test-evidence.json"
```

The report must not already exist; use a fresh filename on each run. Supply
`--approved-pds` or `--unapproved-pds` for authors hosted somewhere other than
`https://bsky.social`. The command checks service identity and freshness,
controlled mode and both author allowlists, and listens to public Jetstream
before creating the posts. It records their original URIs and CIDs immediately.
It checks for an exact CID-scoped active label and an acknowledged publication
in the local dashboard, and observes the unapproved author for two minutes by
default. Health is sampled during observation. The positive timeout defaults to
five minutes; use `--help` for timeout options. The independently observed
negative event and an advancing deployed source cursor provide evidence of the
reader boundary. The separate publisher allowlist is tested with an isolated
automated test; this live test does not route an unapproved post to it.

A `verified` result is a bounded observation, not a guarantee about future
labels. Any failed request, stale or unhealthy telemetry, missing event, service
restart, changed configuration, or timeout is inconclusive. A real active label
on the unapproved post is a failure. Reports contain public author identifiers,
post URIs and CIDs, and operational observations, but no passwords or tokens.
They are created mode `0600`; review before sharing. Subscriber warning display
still requires manual confirmation in a subscribed client.

The command never deletes posts or corrects labels. Preserve the report first,
then delete the test posts manually if desired and use the
[Ozone correction procedure](../ozone/ozone-operator-runbook.md#6-correct-a-label) to
retract a test label if needed. A request can time out after a server accepted
it: if creation fails or the report is incomplete, inspect both author profiles
before retrying so that an unrecorded public post is not overlooked. Do not
remove or rewrite the pipeline's queues, manifests, or lock files.

## Check the subscriber view

A label returned by `queryLabels` shows that Ozone issued it. Whether a person
sees a warning also depends on their subscription, their label preference, and
the Bluesky client, so the command cannot confirm it. Check it by hand after a
`verified` result:

1. Sign in to Bluesky with a **subscriber account** that is neither test
   author. Confirm it subscribes to the labeler and that **Spoiler** is set to
   **Warn** (see [Subscribe to spoiler protection](../subscription.md)).
2. Open the approved author's profile feed, then the positive post. Expect a
   **Spoiler** warning. Earlier observations found that a direct post view can
   show a badge with the text still visible, so check the feed and the post
   view separately.
3. Open the unapproved author's post. Expect no warning.
4. If nothing appears, refresh and allow a few minutes: Ozone, the Bluesky app
   view, and the client each add delay.
5. Record the UTC time, the client (web, iOS, or Android) and its version, and
   the outcome for each post. Take screenshots that show the post and the
   warning, cropped to exclude unrelated accounts.

A non-subscriber is not expected to see a warning.

## Optional: live detector negative

The automated negative uses an author the reader rejects, so the detector
never classifies it. This optional step checks the other half of the decision
on the running deployment: a post from the **approved** author that contains
no configured tag is classified and does not receive a label. Run it only when
the team agrees to create one more public post.

1. Choose the post text and confirm that the deployed rules do not match it.
   On the VM, find the deployed tag file in `detectors.tag_config` of
   `/etc/spoiler-pipeline/pipeline.json` (a relative path resolves within the
   release; reading the file needs `sudo`). Then run the check with the
   release's own Python:

   ```shell
   cd /opt/spoiler-pipeline/current
   .venv/bin/python -c 'import sys; from spoiler_interface.spoiler_core.spoiler_detector import load_detector; print(load_detector(sys.argv[1]).detect(sys.argv[2]).is_spoiler)' \
     config/spoiler_tags.json "Control post: a quiet walk by the harbour."
   ```

   Replace `config/spoiler_tags.json` if the deployed configuration names a
   different file. Continue only if it prints `False`. The default rules
   include common words such as `dies` and `killed`, so check every candidate
   text.
2. Open the dashboard through the [SSH tunnel](deployment-vm-access.md#open-the-dashboard)
   and confirm the stream shows **Up to date**. Note the **Ingested**,
   **Detected**, and **Labels queued** values under **Lifetime activity**.
3. From the approved author's account, publish the text. Do not edit the post:
   an edit creates a new CID that the reader does not process. Record the UTC
   time and the `https://bsky.app/profile/.../post/...` link.
4. Watch the dashboard. **Ingested** and **Detected** should each rise by one
   while **Labels queued** stays the same, and the post should not appear in
   **Stats for Nerds**. The counters are totals for every accepted author, so
   another post from an approved author in the same interval makes this
   comparison inconclusive. The counters matter because a missing label alone
   cannot distinguish "classified as negative" from "never received".
5. Wait at least two minutes (the automated test's default negative window),
   then query the labeler from any machine with a checkout of this repository.
   The helper sends unauthenticated GET requests only and prints dated JSON:

   ```shell
   python tests/label_query.py \
     --service-url https://YOUR_OZONE_ORIGIN \
     --labeler-did did:plc:4yghks6ix2pdfkxwir4xl6ol \
     --negative "https://bsky.app/profile/YOUR_APPROVED_HANDLE/post/RKEY"
   ```

   Expect `"status": "verified"` and `"result": "pass"` for the post. A
   `"result": "error"` means a lookup failed or the post is gone; that is
   inconclusive, not a negative.

Like the automated negative, this is a bounded observation: it does not prove
that a label can never appear later. Delete the post afterwards if desired.

## Observed automated run (2026-12-08)

The operator ran the command from test checkout commit
`b51e55a4696f2227f78fc9be793879e7bc659439` against the already deployed
pipeline release `d8b93ed32ed7e7cb427b9a8ff1452c05edc816a5`. The command
reported `verified` at 23:36:45 UTC. This was a test-command run against the
existing release, not a deployment of the test branch. The operator confirmed
the test checkout commit separately with `git rev-parse HEAD`.

- The approved author's [post](https://bsky.app/profile/spoilerer210.bsky.social/post/3n46z6k2wc72s)
  was observed on Jetstream, appeared in acknowledged publication evidence,
  and had an active `spoiler` label from
  `did:plc:4yghks6ix2pdfkxwir4xl6ol` matching its original CID
  `bafyreicj3ifoz5ptxfysi6xyqta5gda5cmhglukprnslxj24ian5t245f4`. The operator
  independently confirmed the spoiler warning appeared in a subscribed client.
- The separate unapproved author's [post](https://bsky.app/profile/unapprovedspoil210.bsky.social/post/3n46z6kcp3b2o)
  was observed on Jetstream but had no active label during the 124.45-second
  bounded observation. The reader and publisher configurations both excluded
  that author's DID. The reader's upstream filter means this live observation
  does not independently exercise the publisher guard; isolated automated tests
  cover that boundary.
- The report recorded 26 health samples. The reader was connected and caught
  up, and publisher supervision reported `running` at the recorded start and
  end snapshots. Configuration and detector-rule SHA-256 values were
  `6ecfeb4a36a87c1e4431955acb06f5f51d74e32756ea5d75e09fa3b3a7c3f737` and
  `7f3499509acc74128033958f3941fcc60073275cd1fb5b9dbdca40c6ae85c787`,
  respectively. This single controlled run does not establish sustained
  capacity or guarantee that an unapproved post can never receive a label.

The operator retained the root-readable report at
`/home/azureuser/live-test-evidence.json`. Post deletion and positive-label
correction remain optional manual cleanup steps after recording the evidence.

## Observed demo evidence (2026-12-08)

On the temporary two-vCPU, 4-GiB VM, Ozone and PostgreSQL were already
running under Docker Compose. The pipeline used one detector, one publisher,
and one shard for each queue. Its service used about 76 MiB during a short
controlled-feed observation; this is not a full-feed capacity measurement.

The initial dry-run release encountered detector SQLite lock timeouts while
the reader checkpointed every filtered event. The checkpoint-batching release
resumed from the saved cursor and processed a fresh approved-author post:
one ingestion, detection, label job, and simulated publication. Rollback to
the earlier release and forward again preserved those totals. A VM reboot
returned Docker, Caddy, PostgreSQL, Ozone, and the pipeline to running state;
PostgreSQL reported healthy and the dry-run totals and stream cursor persisted.

Controlled mode used separate queues, approved reader and publisher author
DIDs, and a new [test post](https://bsky.app/profile/spoilerer210.bsky.social/post/3n46i7oowdc2u).
The publisher retried twice before acknowledging the label; the reason was not
available in the observed logs. The public label query returned a non-negated
`spoiler` label matching the current post CID at 2026-12-08 18:32 UTC. The
operator confirmed the warning appeared in a subscribed Bluesky client.
This was one controlled test, not proof of sustained production capacity or a
backup and restore test.

The tested pipeline release was commit
`d8b93ed32ed7e7cb427b9a8ff1452c05edc816a5`; subsequent documentation-only
changes are not evidence that another commit was deployed.
