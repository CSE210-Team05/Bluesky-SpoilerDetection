# Ozone: TL;DR

**Ozone is the labeler service.** It receives authorized moderation actions,
issues labels under the labeler's identity, and lets operators review or correct
those actions. In the recorded demo it runs on the same Azure VM as the Python
pipeline, but as a separate service.

## How a label reaches a reader

```mermaid
flowchart LR
    Pipeline["Python publisher"] -->|signs in and sends action| PDS["Moderator account's PDS"]
    PDS -->|labeler proxy| Ozone["Ozone labeler"]
    Ozone -->|issues spoiler label| Label["Label: source DID, post URI and CID"]
    Label --> Client["Subscribed Bluesky client"]
    Client -->|according to user preference| Warning["Spoiler warning"]
```

The publisher signs in to the **moderator account's own PDS**. That PDS
forwards the action to Ozone; the account must be authorized to apply labels.
The labeler's DID identifies the source of the resulting label. A subscriber's
client and label preference determine how the label is displayed.

## Where Ozone runs

```mermaid
flowchart LR
    Internet["HTTPS requests"] --> Caddy["Caddy: HTTPS proxy"]
    subgraph VM["Temporary Azure VM"]
        Caddy --> Ozone["Ozone container"]
        Ozone --> DB["PostgreSQL container"]
        Pipeline["Python pipeline service"] -.->|publishes through moderator PDS| Internet
    end
```

Caddy forwards public HTTPS requests to Ozone on loopback. PostgreSQL stores
Ozone's data; the pipeline's queues are separate SQLite databases. The VM is
temporary. A reboot check is not a tested backup and restore.

## What was verified

A controlled replay published a real label and an operator confirmed a warning
in a subscribed client on December 5, 2026. Later, a controlled live-stream
test on December 8 observed an approved post labeled and an unapproved post
unlabeled during a bounded observation. These are dated demonstrations, not
guarantees of current availability or detector accuracy.

- [Ozone operator runbook](ozone-operator-runbook.md): access, controlled
  publication, verification, and correction.
- [Publication evidence](ozone-publication-evidence.md): replay, retries,
  restart, and correction.
- [Deployed live test](../deployment/deployment-live-test.md): live-stream
  procedure and results.
