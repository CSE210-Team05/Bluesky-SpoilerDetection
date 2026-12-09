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

The automated test below differs from the
[manual automatic-labeling procedure](deployment-automatic-labeling-verification.md),
which runs a separate temporary coordinator and uses a same-author nonmatching
post as its negative control. The deployed-pipeline result below records
a separate run.

## Automated controlled live test

The explicit `spoiler-live-test` command creates **two public posts** on the
existing controlled deployment. It does not start or reconfigure the pipeline.
It prompts for each test author's app password without echoing it. Never use the
pipeline service's labeler credentials as author credentials. Run the command
only when the team has agreed to create the posts and observe the running VM.

Use a checkout of the test branch on the VM with the package installed in a
Python 3.11+ environment. The operator needs read access to the deployed config,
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
