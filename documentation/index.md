# Bluesky Spoiler Detection

This project consumes Bluesky post-create events, durably queues them, checks
post text for configured spoiler keywords, and can publish CID-scoped labels.
It is a queue-based, multi-process pipeline with a local dashboard. Publishing
defaults to a dry run; real publication requires an explicit live mode.

The documentation covers the supported operational path and the checks that
protect it:

- [Subscribe to spoiler protection](subscription.md) explains how to use the labeler.
- [Pipeline](pipeline.md) describes component boundaries and delivery guarantees.
- [Operations](operations.md) explains local startup, configuration, and metrics.
- [Quality gates](quality-gates.md) documents coverage and throughput requirements.

The full design rationale remains in
[`architecture.md`](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/blob/main/architecture.md),
and contributor workflow is in
[`CONTRIBUTING.md`](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/blob/main/CONTRIBUTING.md).

## Data flow

```text
Bluesky Jetstream
        |
        v
 durable post queue -> detector workers -> durable label queue -> publisher workers
        |                    |                    |                  |
        `--------------------+--------------------+------------------'
                                     |
                              metrics snapshot
                                     |
                              local dashboard
```

The reader saves accepted posts and advances its cursor in one transaction.
A positive post is acknowledged only after its deterministic label job is
durable. In live mode a label job is acknowledged after publication succeeds;
in dry-run mode an acknowledgement represents a simulation.

## Ozone and the Azure demo

Start with the [system overview](ozone/ozone-system-overview.md) to understand
how Jetstream, the Python pipeline, Ozone, and a subscribed client fit together.
The VM and its labeler are temporary; dated observations do not guarantee
current availability.

For a quick architectural view, see [Ozone: TL;DR](ozone/ozone-tldr.md),
[Azure VM: TL;DR](deployment/deployment-azure-vm-tldr.md), and
[Python pipeline deployment: TL;DR](deployment/deployment-pipeline-tldr.md).

Choose a guide for your task:

- [Connect to the VM](deployment/deployment-vm-access.md): SSH, the dashboard
  tunnel, and interpreting health signals.
- [Deploy the pipeline](deployment/deployment-pipeline.md): releases,
  configuration, persistent state, and rollback.
- [Operate Ozone](ozone/ozone-operator-runbook.md): service access, controlled
  publication, and correcting a label.
- [Review the deployed live test](deployment/deployment-live-test.md): the test
  procedure and the December 8, 2026 observations.
- [Review Ozone publication evidence](ozone/ozone-publication-evidence.md):
  controlled retry, restart, and correction experiments.
- [Run the manual labeling test](deployment/deployment-automatic-labeling-verification.md):
  a separate coordinator with matching and nonmatching posts from one author.

The live tests create public posts and real labels. The public documentation
site is separate from the loopback-only operational dashboard.
