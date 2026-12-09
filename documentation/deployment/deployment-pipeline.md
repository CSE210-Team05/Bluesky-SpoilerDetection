# Azure pipeline service

This runbook runs the pipeline separately from the existing Ozone and PostgreSQL
containers; [Azure deployment](index.md) shows how the two fit on the VM. It is a temporary demo on the team's Ubuntu VM, not a backup or a
production deployment. The VM owner must monitor credits, disk space, and access.
Only deploy commits the team has selected. The examples use a Linux operator
with approved SSH and sudo access. Teammates can follow the
[VM connection guide](deployment-vm-access.md) for the temporary shared-account
arrangement; keep the shared SSH key private and never disclose service credentials.

## How a deployment is organized

A **release** is a selected Git commit unpacked into its own directory with a
Python virtual environment. The `current` symbolic link points systemd to the
release it should run. A symbolic link is a filesystem pointer: switching it
selects different code without moving the persistent queues.

| Location | Purpose |
| --- | --- |
| `/opt/spoiler-pipeline/releases/<commit>/` | Root-owned code and Python environment for one release |
| `/opt/spoiler-pipeline/current` | Link to the selected release |
| `/etc/spoiler-pipeline/` | Configuration and, for live publishing, protected credentials |
| `/var/lib/spoiler-pipeline/` | Writable queue databases and supervisor state |
| `/etc/systemd/system/spoiler-pipeline.service` | Instructions systemd uses to run the coordinator |

This separation keeps queue state when code changes, and makes selecting a
previous release straightforward. The tradeoff is that older code may not
understand a database migrated by newer code: check schema compatibility before
rolling back. The service runs under a dedicated Linux account; the SSH
`azureuser` is the operator, not the pipeline process.

```mermaid
flowchart TB
    Commit["Selected Git commit"] -->|unpack and install dependencies| Release["Release directory with Python environment"]
    Current["current: symbolic link"] -->|points to| Release
    Systemd["systemd service"] -->|starts coordinator through current| Current
    Credentials["Protected live credentials"] --> Systemd
    Systemd --> Coordinator["Coordinator"]
    Config["Pipeline configuration"] --> Coordinator
    Coordinator --> State["Persistent SQLite queues and status"]
```

A release moves through these steps:

```mermaid
flowchart TB
    Select["Select and review commit"] --> Prepare["Prepare release and install dependencies"]
    Prepare --> Stop["Stop old coordinator and workers"]
    Stop --> Switch["Point current to new release"]
    Switch --> Start["Start service"]
    Start --> Check["Check service, logs, and dashboard"]
```

Preparing a release does not activate it, so a failed preparation leaves the
running release untouched. The old coordinator and its children must stop
before the switch, because two coordinators must never share the same queues.

The first-time setup commands below create
accounts and paths; do not repeat them blindly on an existing deployment.
Nothing in this guide should be interpreted as evidence that a given release is
currently running. The observations later on this page are dated.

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

## Prepare the first installation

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

## Prepare a selected release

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
deployments leave them in place; copying the default configuration again would
overwrite the existing configuration.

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

For the dashboard tunnel and health signals, see
[VM access](deployment-vm-access.md#open-the-dashboard). Keep the metrics bind
on loopback and do not expose its port in Azure or a reverse proxy.

## Controlled live verification

Dry-run acknowledgements create simulated publication history; never reuse its
label queue for live verification. Stop the service, create a separate
service-owned `/var/lib/spoiler-pipeline/controlled` directory, and change
both database paths and the status path to that directory. Set reader and
publisher author DID lists to the approved test authors, use `mode: controlled`
and provide the `publishers.live` block and credentials described in
[Operations](../operations.md#live-label-publishing). Verify both allowlists and
the labeler destination before starting. Never choose unrestricted mode.
Use fresh test posts, verify the real label and subscriber behavior using the
[controlled live pipeline test](deployment-live-test.md), and record
observed evidence. A simulated acknowledgement is not a live label.

After a planned VM reboot, verify both containers, Caddy, and this service are
running independently, then inspect logs, queue age, and source lag. A reboot
is not evidence of successful live publication. Monitor disk growth and a
halted publisher: the reader can continue accumulating durable work. Restore
and disaster-recovery testing are separate work; this guide does not establish
a backup policy.

## Testing and recorded results

For the test command, what it checks, and the December 8 observations, see
[Controlled live pipeline test](deployment-live-test.md). The test creates
public posts and publishes a real label.
