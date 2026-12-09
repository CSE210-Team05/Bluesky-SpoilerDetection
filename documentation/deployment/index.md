# Azure deployment

For the course demo, the team ran the whole system on one temporary Ubuntu
virtual machine (VM) in Microsoft Azure: the Ozone labeler that issues labels,
and the Python pipeline that decides what to label. This page explains what
runs on that VM, how the parts reach each other, and why it is arranged this
way. Unfamiliar terms are defined in the [glossary](../glossary.md).

The description comes from the operator runbook checked on 2026-12-05 and the
deployment observed on 2026-12-08. It is not a claim that the VM is running
now: its availability, network rules, and deployed code may have changed. It is
a demo, not a production deployment, and no backup has been tested.

## What runs where

```mermaid
flowchart LR
    subgraph Internet
        Jetstream["Bluesky Jetstream"]
        ModPDS["Moderator account's PDS"]
        Consumers["Label consumers:<br/>Bluesky services, queryLabels"]
        Teammate["Teammate's computer"]
    end
    subgraph VM["Temporary Azure VM, Ubuntu"]
        Caddy["Caddy<br/>public HTTPS"]
        subgraph Compose["Docker Compose"]
            Ozone["Ozone<br/>127.0.0.1:3000"]
            Postgres[("PostgreSQL<br/>Docker volume")]
        end
        subgraph Unit["systemd: spoiler-pipeline.service"]
            Pipeline["Coordinator, reader,<br/>detectors, publishers"]
            Gateway["Metrics gateway and dashboard<br/>127.0.0.1:8765"]
        end
        Queues[("SQLite queues<br/>/var/lib/spoiler-pipeline")]
        SSH["SSH server"]
    end
    Jetstream -->|"post events (outbound WebSocket)"| Pipeline
    Pipeline -->|"sign in, send label event (outbound HTTPS)"| ModPDS
    ModPDS -->|"proxied label event (HTTPS)"| Caddy
    Consumers -->|HTTPS| Caddy
    Caddy --> Ozone
    Ozone --> Postgres
    Pipeline --> Queues
    Gateway -->|reads| Queues
    Teammate -->|"SSH (port 22)"| SSH
    SSH -.->|"tunnel to loopback"| Gateway
```

| Part | How it runs | Where it listens | Why |
| --- | --- | --- | --- |
| Caddy | System service, enabled at boot | Public HTTPS | Terminates HTTPS and forwards requests to Ozone, so Ozone itself is never exposed. Configured in `/etc/caddy/Caddyfile`. |
| Ozone | Docker container `ghcr.io/bluesky-social/ozone:0.1` | `127.0.0.1:3000` | The labeler service. Only Caddy on the same machine can reach it. |
| PostgreSQL | Docker container `postgres:14.11-bookworm` | Port mapping not recorded in these docs | Stores Ozone's data in the `ozone-spoiler-demo_ozone-postgres` Docker volume. |
| Pipeline | systemd service `spoiler-pipeline.service`, run as the `spoiler-pipeline` Linux user | Dashboard on `127.0.0.1:8765` | Reads Jetstream, detects spoilers, and publishes labels. A dedicated user limits what the service can touch. |
| SSH | Ubuntu SSH server, shared `azureuser` account | Port 22 | Teammates administer the VM and tunnel to the dashboard. See [VM access](deployment-vm-access.md). |

The Ozone image tag is not immutable. Record its digest before rebuilding if
the exact version matters.

## How the parts talk to each other

1. **Posts in.** The pipeline opens an outbound WebSocket to public Jetstream
   instances and receives post events. Nothing needs to connect in to the
   pipeline.
2. **Labels out.** A publisher signs in at the moderator account's own personal
   data server (PDS) and sends the label event there with an
   `atproto-proxy` header naming the labeler. The PDS forwards it to the
   labeler's advertised HTTPS endpoint, which is Caddy on this VM, and Caddy
   passes it to Ozone. The pipeline never calls Ozone directly: the PDS
   forwards the request with a service-auth token for the moderator account,
   and Ozone checks that account's role. The details
   are in [Live label publishing](../operations.md#live-label-publishing).
3. **Labels read.** Bluesky services and anyone using the public
   `com.atproto.label.queryLabels` endpoint read labels from Ozone through
   Caddy.
4. **Operators in.** Teammates connect over SSH. The dashboard listens only on
   the VM's loopback interface, so a browser reaches it through an SSH tunnel.
   The dashboard can show recent post text; never expose its port publicly.

As recorded in the runbook, Azure allowed HTTP and HTTPS from anywhere. On
2026-12-08 the team added a temporary rule allowing SSH from any IP address;
SSH key authentication still applies, and the VM owner should remove the rule
when it is no longer needed.

## Why one VM, two services

Ozone and the pipeline are deliberately separate services. The pipeline can be
stopped, redeployed, or rolled back without touching Ozone or its database, and
the pipeline's SQLite queues are independent of Ozone's PostgreSQL data.
Sharing one VM kept the demo simple and cheap. The cost is a shared point of
failure: if the VM stops, both stop. The two services also share limited
resources; the observed VM had 2 vCPUs and 4 GiB of memory.

## Files on the VM

| Path | What it holds |
| --- | --- |
| `/opt/spoiler-pipeline/releases/<commit>/` | Code and Python environment for one pipeline release |
| `/opt/spoiler-pipeline/current` | Symbolic link to the release systemd runs |
| `/etc/spoiler-pipeline/pipeline.json` | Pipeline configuration (no secrets) |
| `/etc/spoiler-pipeline/credentials.env` | Labeler credentials for live publishing; see [secrets handling](secrets.md) |
| `/var/lib/spoiler-pipeline/` | SQLite queues and supervisor status |
| `/etc/systemd/system/spoiler-pipeline.service` | The service unit, copied from `deploy/spoiler-pipeline.service` |
| `~/ozone-spoiler-demo/compose.yaml` | Ozone and PostgreSQL container definitions |
| `~/ozone-spoiler-demo/compose.override.yaml` | Sets both containers to `restart: unless-stopped` |
| `~/ozone-spoiler-demo/ozone.env`, `postgres.env` | Ozone and PostgreSQL service credentials; see [secrets handling](secrets.md) |
| `/etc/caddy/Caddyfile` | Caddy's HTTPS and reverse-proxy configuration |

## Startup and recovery

Docker and Caddy are enabled at boot, and both containers restart unless
stopped by hand. The pipeline unit is enabled for `multi-user.target`;
systemd restarts it 10 seconds after a failure and allows 45 seconds for a
clean stop before killing remaining processes (`deploy/spoiler-pipeline.service`).

A planned reboot on 2026-12-08 brought Docker, Caddy, PostgreSQL, Ozone, and
the pipeline back, and the pipeline's totals and stream cursor persisted (see
[the recorded demo evidence](deployment-live-test.md#observed-demo-evidence-2026-12-08)).
A reboot is not a backup. Restoring Ozone's database and signing material on a
new machine has not been tested; both are part of the labeler's identity and
history.

## Where to go next

- [VM access](deployment-vm-access.md): connect over SSH and open the dashboard.
- [Releases and rollback](deployment-pipeline.md): install, switch, and roll
  back pipeline releases.
- [Secrets handling](secrets.md): where each credential lives and how to treat it.
- [Ozone operator runbook](../ozone/ozone-operator-runbook.md): administer the
  labeler and correct labels.
- [Controlled live test](deployment-live-test.md): check the running deployment
  end to end.
