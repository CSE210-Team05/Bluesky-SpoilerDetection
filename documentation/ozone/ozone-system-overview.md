# How labeling works

The pipeline decides which posts look like spoilers; **Ozone** issues the
labels. A label is a small signed statement, here "this exact post version is
a `spoiler`", published under the labeler's identity. Only people who
subscribe to the labeler see its labels, and each subscriber chooses whether a
labeled post is shown with a warning, hidden, or shown normally.

This page follows one post from creation to a subscriber's warning, explains
how the publisher reaches Ozone, and shows how a label can change afterwards.
Terms such as DID, PDS, and CID are defined in the [glossary](../glossary.md).
It describes the controlled demo recorded in December 2026; it is a map of the
system, not a claim that the temporary labeler is running now.

## From post to warning

```mermaid
flowchart TB
    Author["Post author"] -->|creates post| AuthorPDS["Author's PDS"]
    AuthorPDS -->|"repository events, via the network relay"| Jetstream["Jetstream"]
    Jetstream -->|post events| Pipeline["Spoiler pipeline:<br/>reader, detectors, publishers"]
    Pipeline -->|"sign in, send label event"| ModPDS["Moderator account's PDS"]
    ModPDS -->|"proxied to the labeler"| Ozone["Ozone labeler"]
    Ozone -->|signed spoiler label| AppView["Bluesky app view"]
    AppView -->|"labels from subscribed labelers"| Client["Subscriber's Bluesky client"]
    Client -->|"warn, hide, or show"| Reader["Subscriber"]
```

1. **Jetstream** delivers public post events. The pipeline's reader keeps new
   posts. In the controlled demo it kept only posts from approved author DIDs
   (`reader.author_dids`).
2. **Detector workers** check each post's text against the configured spoiler
   tags. A match becomes a label job in a second durable queue; a non-match is
   finished with no label.
3. A **publisher worker** signs in at the moderator account's PDS and sends a
   label event through it to Ozone. In controlled mode it first checks the
   post's author against its own allowlist (`publishers.author_dids`), so a
   queued or replayed job from another author is never sent.
4. **Ozone** issues the `spoiler` label under the labeler's DID.
5. The **Bluesky app view** adds labels from the labelers a user subscribes
   to, and the user's **client** applies the user's preference for the
   `spoiler` label.

The queues between steps mean a temporary failure in one step does not lose
work waiting for the next. Delivery is **at least once**: a job can be
retried, so the design makes a retry harmless instead of trying to prevent
it. The next section shows how.

## How the publisher sends a label

The publisher never talks to Ozone directly and holds no Ozone admin
credentials. It signs in to the **moderator account's own PDS** with an app
password (`com.atproto.server.createSession`), then sends
`tools.ozone.moderation.emitEvent` to that PDS with the header
`atproto-proxy: <labeler DID>#atproto_labeler`. The PDS forwards the request
to the labeler's advertised endpoint with a service-auth token for the
moderator account, and Ozone checks that the account has the **moderator**
role. This uses the AT Protocol's standard
[service proxying](https://atproto.com/specs/xrpc), so access can be granted
or revoked per account in Ozone.

The event is a label event (`modEventLabel`) with `createLabelVals: ["spoiler"]`
and an empty `negateLabelVals`. Its subject is a `com.atproto.repo.strongRef`:
the post's AT URI **and** CID, so the label applies to the exact version that
was classified. Its `externalId` is the label job ID, a hash of the post URI,
CID, and label value. Ozone rejects a second event with the same `externalId`
for the same subject with `DuplicateExternalId`, and the publisher treats that
as "already published". That is what makes retries safe.

Configuration, credentials, and the full failure table are in
[Live label publishing](../operations.md#live-label-publishing).

## Label lifecycle

```mermaid
flowchart TB
    None["No label"] -->|publisher's label event accepted| Active["Active spoiler label"]
    Active -->|same job delivered again| Duplicate["Ozone answers DuplicateExternalId,<br/>label unchanged"]
    Duplicate --> Active
    Active -->|identical label emitted another way| Upsert["One label kept, with a new<br/>id, cts, and signature"]
    Upsert --> Active
    Active -->|moderator removes it in Ozone| Negated["Negated: record with neg true"]
```

- **Create.** Ozone accepts the publisher's event and issues an active label.
  The publisher acknowledges the label job only after this succeeds.
- **Duplicate delivery.** If the job is delivered again, for example after a
  lost response or a publisher crash, Ozone answers `DuplicateExternalId` and
  the label is unchanged. This was observed against the real service on
  2026-12-05 ([evidence](ozone-publication-evidence.md)).
- **Identical re-emit.** If the same label is emitted again without the
  `externalId` check, for example from the Ozone web interface, Ozone keeps a
  single label but gives it a new id, `cts` timestamp, and signature. This
  comes from Ozone's implementation, not a protocol guarantee.
- **Negate (correct).** A moderator removes the label in the Ozone web
  interface. Ozone then serves a record with `neg: true`, which retracts the
  label. The pipeline has no correction command; see
  [Correct a label](ozone-operator-runbook.md#6-correct-a-label).

After a correction, the pipeline does not send the label again for the same
post version: the label queue refuses a job whose ID is already in its
published-label history. A fresh label queue has no such history, and what
Ozone does with a resent `externalId` after a negation has not been tested.

**Edits and deletes.** The reader processes only post **creates**. Editing a
post produces a new CID; the existing label stays attached to the original
version, and the new version is not classified. Deletes need no action.

**Dry run.** In `dry-run` mode the publisher prints and acknowledges a
simulated label. No label exists in Ozone.

## Where it runs

In the demo, Ozone (with its PostgreSQL database) and the pipeline ran as
separate services on one temporary Azure VM. Caddy received public HTTPS
requests and forwarded them to Ozone on the VM's loopback interface; the
pipeline ran under systemd. See [Azure deployment](../deployment/index.md)
for the layout and the reasons behind it.

## What the recorded tests show

- **2026-12-05, replay.** A post replayed from a file received a real label,
  and an operator saw the warning in a subscribed client. Duplicate delivery,
  a lost response, a publisher restart, and a manual correction were also
  exercised. See [Ozone publication evidence](ozone-publication-evidence.md).
- **2026-12-08, live stream.** The automated controlled live test recorded an
  active `spoiler` label for a new approved-author post with the matching
  source DID, URI, and CID; the operator confirmed a warning in a subscribed
  client. A matching post from an unapproved author remained unlabeled during
  a healthy 124.45-second observation. That negative exercises the reader
  filter; isolated tests cover the separate publisher guard. See the
  [recorded run](../deployment/deployment-live-test.md#observed-automated-run-2026-12-08).

These are bounded demonstrations with keyword rules and controlled authors,
not measurements of full-feed capacity or detector accuracy.

## Where to go next

- [The spoiler label](../spoiler-label.md): the published label definition.
- [Ozone operator runbook](ozone-operator-runbook.md): administer the labeler,
  publish a controlled test label, and correct a label.
- [Controlled live test](../deployment/deployment-live-test.md): check the
  deployed pipeline end to end.
- [Subscribe to spoiler protection](../subscription.md): the subscriber's view.
