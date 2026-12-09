# Azure pipeline service

This runbook runs the pipeline separately from the existing Ozone and PostgreSQL
containers. It is a temporary demo on the team's Ubuntu VM, not a backup or a
production deployment. The VM owner must monitor credits, disk space, and access.
Only deploy commits the team has selected. The examples use a Linux operator
with approved SSH and sudo access. Teammates can follow the
[VM connection guide](azure-vm-access.md) for the temporary shared-account
arrangement; keep the shared SSH key private and never disclose service credentials.

## Inspect before installing

SSH as the VM operator (replace the key path and host with the owner's values):

```shell
ssh -i ~/.ssh/your-vm-key azureuser@your-vm-host
hostname; uptime; nproc; free -h; df -h /
systemctl is-active docker caddy
sudo docker compose -f ~/ozone-spoiler-demo/compose.yaml ps
sudo docker stats --no-stream
python3 --version
```

The observed VM has 2 vCPUs and 4 GiB RAM. Begin with one detector, one
publisher, and one shard for each queue. Observe CPU, available memory, disk,
queue depth and age, source lag, and throughput before increasing counts. The
approved-author reader filter reduces stored jobs, but Jetstream still sends
the public stream, so it does not eliminate network and reader load. Empty
queues alone do not establish freshness. A small controlled test is not a
full-feed capacity benchmark.

## Install a selected release

Install the matching Ubuntu virtual-environment package if `python3 -m venv`
fails (for Python 3.12, `sudo apt-get install python3.12-venv`).

The following commands create an unprivileged service account, a root-owned
release tree, and a separate writable state directory. Run from the operator's
shell. They do not change the Ozone compose files or its database.

```shell
sudo useradd --system --home-dir /nonexistent --shell /usr/sbin/nologin spoiler-pipeline
sudo install -d -o root -g root -m 755 /opt/spoiler-pipeline /opt/spoiler-pipeline/releases
sudo install -d -o spoiler-pipeline -g spoiler-pipeline -m 750 /var/lib/spoiler-pipeline
sudo install -d -o root -g spoiler-pipeline -m 750 /etc/spoiler-pipeline
sudo git clone --mirror https://github.com/CSE210-Team05/Bluesky-SpoilerDetection.git /opt/spoiler-pipeline/source.git
```

For each release, obtain and review the full commit ID first, then set it in
the shell below. The release directory must not already exist. Fetching a
commit does not deploy it. A release is immutable after installation.

```shell
COMMIT='<full-selected-commit-sha>'
sudo git --git-dir=/opt/spoiler-pipeline/source.git fetch origin
sudo git --git-dir=/opt/spoiler-pipeline/source.git cat-file -e "$COMMIT^{commit}"
sudo mkdir /opt/spoiler-pipeline/releases/$COMMIT
sudo sh -c 'git --git-dir=/opt/spoiler-pipeline/source.git archive "$1" | tar -x -C "/opt/spoiler-pipeline/releases/$1"' sh "$COMMIT"
sudo python3 -m venv /opt/spoiler-pipeline/releases/$COMMIT/.venv
sudo /opt/spoiler-pipeline/releases/$COMMIT/.venv/bin/python -m pip install /opt/spoiler-pipeline/releases/$COMMIT
printf '%s\n' "$COMMIT" | sudo tee /opt/spoiler-pipeline/releases/$COMMIT/COMMIT
```

If any command fails, stop and investigate; do not switch to the incomplete
release. Installing dependencies needs access to the Python package index. The
first deployment needs the service unit and configuration below. Subsequent
deployments leave them in place.

```shell
sudo install -o root -g root -m 644 /opt/spoiler-pipeline/releases/$COMMIT/deploy/spoiler-pipeline.service /etc/systemd/system/spoiler-pipeline.service
sudo cp /opt/spoiler-pipeline/releases/$COMMIT/config/pipeline.json /etc/spoiler-pipeline/pipeline.json
sudo chown root:spoiler-pipeline /etc/spoiler-pipeline/pipeline.json
sudo chmod 640 /etc/spoiler-pipeline/pipeline.json
sudo install -d -o spoiler-pipeline -g spoiler-pipeline -m 750 /var/lib/spoiler-pipeline/dry-run
sudoedit /etc/spoiler-pipeline/pipeline.json
```

Set the following properties in the JSON; retain the other valid settings:

- `databases.posts`: `/var/lib/spoiler-pipeline/dry-run/posts.sqlite3`;
  `databases.labels`: `/var/lib/spoiler-pipeline/dry-run/labels.sqlite3`.
- `databases.post_shards`, `databases.label_shards`, `detectors.workers`, and
  `publishers.workers`: `1` each.
- `publishers.mode`: `dry-run`; remove the legacy `publishers.dry_run` field.
- `reader.author_dids`: an array of approved test-author DIDs. The user must
  confirm the list; do not put credentials in this file.
- `metrics.open_browser`: `false`; keep `metrics.host` as `127.0.0.1`.
- `supervision.status_file`: `/var/lib/spoiler-pipeline/dry-run/supervisor-status.json`.

Relative tag and dashboard paths resolve within the release. Set the same tag
file for detector and metrics. Review the entire configuration and run
`python -m json.tool /etc/spoiler-pipeline/pipeline.json >/dev/null` before
starting. The systemd environment file is optional for dry runs. For live
publishing, create `/etc/spoiler-pipeline/credentials.env` as root with mode
`600`, using a secure editor; put only `SPOILER_LABELER_IDENTIFIER` and
`SPOILER_LABELER_APP_PASSWORD` there. Never echo secrets, put them in shell
history, or commit them. systemd reads this file and passes its variables to
the service; the running service can access its own environment.

## Switch, operate, and roll back

Stop and wait for the old coordinator and its children before switching. Older
versions and manually started workers do not honor coordinator queue locks.
Before selecting an older release, verify its schema compatibility with the
current queues; rollback of code does not roll back database migrations. Do not
remove queue files, manifests, or lock files as a rollback method.

```shell
sudo systemctl stop spoiler-pipeline.service
sudo ln -sfn /opt/spoiler-pipeline/releases/$COMMIT /opt/spoiler-pipeline/current
sudo systemd-analyze verify /etc/systemd/system/spoiler-pipeline.service
sudo systemctl daemon-reload
sudo systemctl enable --now spoiler-pipeline.service
systemctl status spoiler-pipeline.service --no-pager
journalctl -u spoiler-pipeline.service -n 100 --no-pager
cat /opt/spoiler-pipeline/current/COMMIT
```

For later releases, record the previous `readlink -f /opt/spoiler-pipeline/current`
before switching. To roll back, stop the service, switch the symlink to the
recorded compatible release, and restart. Check `systemctl status` and the
journal after either operation. Use `sudo systemctl stop`, `start`, or `restart`
with `spoiler-pipeline.service` for routine control; `journalctl -fu
spoiler-pipeline.service` follows logs. The coordinator handles shutdown and
systemd kills any remaining children after the timeout. Do not operate a second
coordinator or individual workers on the same queues.

From a teammate's workstation, tunnel the loopback dashboard through SSH:

```shell
ssh -i ~/.ssh/your-vm-key -N -L 8765:127.0.0.1:8765 azureuser@your-vm-host
```

Open <http://127.0.0.1:8765/> on the workstation. Keep the VM's metrics bind
on loopback and do not expose its port in Azure or a reverse proxy.

## Controlled live verification

Dry-run acknowledgements create simulated publication history; never reuse its
label queue for live verification. Stop the service, create a separate
service-owned `/var/lib/spoiler-pipeline/controlled` directory, and change
both database paths and the status path to that directory. Set reader and
publisher author DID lists to the approved test authors, use `mode: controlled`
and provide the `publishers.live` block and credentials described in
[Operations](operations.md#live-label-publishing). Verify both allowlists and
the labeler destination before starting. Never choose unrestricted mode.
Use fresh test posts, verify the real label and subscriber behavior using the
[automatic-labeling procedure](automatic-labeling-verification.md), and record
observed evidence. A simulated acknowledgement is not a live label.

After a planned VM reboot, verify both containers, Caddy, and this service are
running independently, then inspect logs, queue age, and source lag. A reboot
is not evidence of successful live publication. Monitor disk growth and a
halted publisher: the reader can continue accumulating durable work. Restore
and disaster-recovery testing are separate work; this guide does not establish
a backup policy.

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
[Ozone correction procedure](ozone-operator-runbook.md#6-correct-a-label) to
retract a test label if needed. A request can time out after a server accepted
it: if creation fails or the report is incomplete, inspect both author profiles
before retrying so that an unrecorded public post is not overlooked. Do not
remove or rewrite the pipeline's queues, manifests, or lock files.

### Observed automated run (2026-12-08)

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
