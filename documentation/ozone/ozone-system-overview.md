# Ozone and the deployed pipeline

This page explains how a post becomes a label in the **controlled demo**
recorded on December 8, 2026. It is a map of the system, not a claim that the
temporary VM is currently running. For the recorded test and its limitations,
see [Azure pipeline evidence](../deployment/deployment-live-test.md#observed-automated-run-2026-12-08).

## The path from post to warning

```text
Bluesky posts -> Jetstream -> Python pipeline on Azure VM
                                 |
                      approved authors only
                                 |
                 post queue -> detector -> label queue
                                                |
                                             publisher
                                                |
                     moderator's PDS --proxy--> Ozone
                                                |
                                           spoiler label
                                                |
                           subscribed Bluesky client's warning
```

1. **Jetstream** delivers public post events. The reader accepts posts from the
   approved author DIDs configured for the controlled demo.
2. The **post queue** saves accepted work in SQLite. Detector workers check
   post text against the configured keyword rules. A matching post becomes a
   label job in a second SQLite queue; a nonmatch does not.
3. The **publisher** independently checks the author allowlist, signs in to an
   Ozone-authorized account's personal data server (PDS), and sends a
   moderation event through that PDS's labeler proxy to Ozone. The post URI,
   CID, and label value identify the label job.
4. **Ozone** is the labeler service. It issues the label under the labeler's
   identity. A user who subscribes to that labeler can see a warning according
   to their client and label preference.

The queues separate receiving posts, detection, and publication: a temporary
failure in one step need not erase work waiting for the next. Delivery is
**at least once**, so retries can occur; job identity and publisher handling
prevent retries from creating a second logical publication.

## What runs on the VM

The Python pipeline runs as a **systemd service**: systemd starts and supervises
the coordinator, which manages the reader, detector workers, publisher workers,
and dashboard. Ozone and PostgreSQL run separately in Docker Compose.
PostgreSQL stores Ozone's data; the pipeline's queues use SQLite.

Caddy receives public HTTPS requests and forwards them to Ozone, which listens
on the VM's loopback interface. The pipeline dashboard also listens on loopback,
but is a separate service: teammates reach it through an SSH tunnel, not the
public documentation site. Dashboard history can include acknowledged post
text, so treat dashboard access as access to runtime data.

The split makes it possible to operate the pipeline and labeler separately,
but both were hosted on the same temporary VM: a VM failure can affect both.
A successful reboot is not evidence that a backup can be restored.

## What the recorded test proves

The December 8 automated controlled live test recorded an active `spoiler`
label for a new approved-author post with the matching source DID, URI, and
CID. The operator also confirmed a warning in a subscribed client. A matching
post from an unapproved author remained unlabeled during a healthy
124.45-second observation. That negative exercises the reader filter; isolated
tests cover the separate publisher guard. See the
[recorded run](../deployment/deployment-live-test.md#observed-automated-run-2026-12-08) for
the exact scope and deployed commit.

This is a bounded demonstration, not a measurement of full-feed capacity or
detector accuracy. The observed setup used keyword rules and controlled
authors. The reader processes text post **create** events; edits produce a new
CID and are not reprocessed by that path. Dry-run acknowledgements simulate
publication and do not mean a live label was issued.

## Where to go next

- [Connect to the Azure VM](../deployment/deployment-vm-access.md) for host access and a
  basic service check.
- [Azure pipeline service](../deployment/deployment-pipeline.md) for releases
  and operation; see the [live test](../deployment/deployment-live-test.md) for
  the procedure and evidence.
- [Ozone operator runbook](ozone-operator-runbook.md) for labeler
  administration and publication checks.
- [Pipeline operations](../operations.md) for queue, publisher, and dashboard
  behavior.
