# Python pipeline deployment: TL;DR

The pipeline runs on the Azure VM as a **systemd service**, separate from the
Ozone containers. The coordinator starts and supervises its reader, detector
workers, publisher workers, and local dashboard.

## How a release is selected

```mermaid
flowchart LR
    Commit["Selected Git commit"] -->|unpack and install dependencies| Release["Release directory with Python environment"]
    Current["current: symbolic link"] -->|points to| Release
    Systemd["systemd service"] -->|starts coordinator through current| Current
    Credentials["Protected live credentials"] --> Systemd
    Systemd --> Coordinator["Coordinator"]
    Config["Pipeline configuration"] --> Coordinator
    Coordinator --> State["Persistent SQLite queues and status"]
```

A **release** contains code from one selected commit and its Python
environment. The `current` symbolic link is a pointer to the selected
release. Configuration and queue state live outside that release, so changing
code does not itself replace the queues.

| Location | What it holds |
| --- | --- |
| `/opt/spoiler-pipeline/releases/<commit>/` | Code and Python environment for one release |
| `/opt/spoiler-pipeline/current` | Pointer to the selected release |
| `/etc/spoiler-pipeline/` | Service configuration and protected live credentials |
| `/var/lib/spoiler-pipeline/` | SQLite queues and supervisor state |
| `/etc/systemd/system/spoiler-pipeline.service` | Instructions for starting the service |

The service runs as the dedicated `spoiler-pipeline` Linux user; the shared
`azureuser` account is used by teammates to administer the VM.

## What happens during deployment

```mermaid
flowchart LR
    Select["Select and review commit"] --> Prepare["Prepare release and install dependencies"]
    Prepare --> Stop["Stop old coordinator and workers"]
    Stop --> Switch["Point current to new release"]
    Switch --> Start["Start service"]
    Start --> Check["Check service, logs, and dashboard"]
```

Preparing a release does not activate it. The operator switches `current`
only after preparation succeeds and the old coordinator and its children have
stopped. Keeping the previous release makes it possible to select it again, but
**rolling back code does not roll back database migrations**. Check that the
older code can read the current queues before rolling back.

## What the running service does

```mermaid
flowchart LR
    Stream["Jetstream"] --> Reader["Reader"]
    Reader --> Posts["SQLite post queue"]
    Posts --> Detector["Detector workers"]
    Detector -->|matching post| Labels["SQLite label queue"]
    Labels --> Publisher["Publisher workers"]
    Publisher -->|live mode via moderator PDS| Ozone["Ozone"]
    Detector -->|nonmatch| Done["Post acknowledged"]
```

The queues retain work between stages. A positive post is acknowledged only
after its label job is durable. The publisher defaults to **dry run**, which
simulates acknowledgements; the recorded controlled live setup restricted
both the reader and publisher to approved authors. Dry-run and live queues
must remain separate.

A running service alone does not prove that the stream is fresh or that labels
are being published. Use the dashboard and the recorded test evidence to check
those separate questions.

- [Pipeline deployment guide](deployment-pipeline.md): preparation, switching,
  configuration, and rollback.
- [VM access guide](deployment-vm-access.md): service checks and dashboard tunnel.
- [Controlled live test](deployment-live-test.md): procedure and dated results.
- [Azure VM: TL;DR](deployment-azure-vm-tldr.md): the host and its services.
