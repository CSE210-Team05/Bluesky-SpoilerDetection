# Azure VM: TL;DR

The team used a temporary Ubuntu virtual machine in Azure to host the Ozone
labeler and the Python pipeline. A **virtual machine (VM)** is a computer
rented from a cloud provider; the team manages the software running on it.

This describes the deployment observed on December 8, 2026. Availability,
network rules, and the deployed code may have changed since then.

## What runs where

```mermaid
flowchart LR
    Public["Public HTTPS clients"] -->|HTTPS| Caddy
    Jetstream["Bluesky Jetstream"] -->|post events| Pipeline
    Pipeline -->|publishes through| PDS["Moderator account's PDS"]
    PDS -->|labeler proxy via HTTPS| Caddy

    subgraph Azure["Temporary Azure VM"]
        Caddy["Caddy HTTPS proxy"] -->|loopback| Ozone
        subgraph Docker["Docker Compose"]
            Ozone["Ozone container"] --> Postgres["PostgreSQL container"]
        end
        Systemd["systemd"] -->|runs| Pipeline["Python pipeline service"]
        Pipeline --> SQLite["SQLite queues on VM disk"]
        Pipeline --> Dashboard["Dashboard on VM loopback"]
    end
```

Caddy handles the public HTTPS connection and forwards requests to Ozone.
Ozone and PostgreSQL run in containers managed by Docker Compose. The Python
pipeline runs separately under **systemd**, the Linux service manager. It
receives events from Jetstream and sends live label actions through the
moderator's PDS.

The services are separate, but share one VM. That makes the demo simpler to
run, while also making the VM a shared point of failure.

## How teammates connect

```mermaid
flowchart LR
    Browser["Teammate's browser"] -->|localhost| Tunnel["SSH tunnel on teammate's computer"]
    Terminal["Teammate's terminal"] -->|SSH with team key| VM["Azure VM"]
    Tunnel -->|encrypted SSH connection| VM
    VM -->|loopback only| Dashboard["Pipeline dashboard"]
```

SSH provides host access. In the observed temporary setup, teammates share the
`azureuser` account and a private key, so their actions use the same Linux
permissions and are difficult to attribute individually. An Ozone login is
separate and does not grant SSH access.

The team added a temporary rule allowing SSH attempts from any IP on December
8, 2026; authentication still applies. The owner should remove that rule when
it is no longer needed. The dashboard is **not public**: the SSH tunnel reaches
its loopback address on the VM. It can include recent post text.

## What to remember

- `active` means systemd considers the pipeline service running; check stream
  freshness, queues, and publisher health to understand the pipeline.
- VM restart recovery was observed in the demo, but an isolated backup and
  restore was not verified. The Ozone database and signing material matter to
  its identity and history.
- Both services share limited VM CPU, memory, and disk. The small controlled
  test is not a full-feed capacity measurement.

For connection steps, see [VM access](deployment-vm-access.md). For release
management, see [pipeline deployment](deployment-pipeline.md). For the broader
labeling path, see [Ozone: TL;DR](../ozone/ozone-tldr.md).
