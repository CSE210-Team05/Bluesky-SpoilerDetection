# Glossary

This project sits on top of the AT Protocol and Bluesky, and borrows terms
from queueing systems and cloud hosting. This page defines each term the way
these docs use it. Protocol terms link to the
[AT Protocol glossary](https://atproto.com/guides/glossary) and specifications,
which are the authority when they differ from a short definition here.

## AT Protocol and Bluesky

**AT Protocol (atproto)**
:   The open protocol Bluesky is built on. Accounts keep their data in
    repositories hosted by personal data servers, and other services read that
    data over the network. See the [protocol overview](https://atproto.com/guides/overview).

**Bluesky**
:   The social app built on the AT Protocol, available on the web at
    `bsky.app` and as mobile apps. Test posts and subscriber checks in these
    docs use it.

**Handle**
:   A readable account name such as `210-spoilerlabel-1.bsky.social`. A handle
    can change, so the pipeline identifies accounts by DID instead.
    See the [handle specification](https://atproto.com/specs/handle).

**DID (decentralized identifier)**
:   An account's permanent identifier, for example
    `did:plc:4yghks6ix2pdfkxwir4xl6ol`. Author allowlists in this project accept
    `did:plc` and `did:web` DIDs. A DID is public; it is not a credential.
    See the [DID specification](https://atproto.com/specs/did).

**PDS (personal data server)**
:   The server that hosts an account's repository and signs the account in.
    The publisher signs in at the moderator account's own PDS, which forwards
    labeling requests to Ozone.

**Record and collection**
:   A record is one item in an account's repository. A post is a record in the
    `app.bsky.feed.post` collection, which is the only collection the reader
    accepts.

**AT URI**
:   The address of a record, such as
    `at://did:plc:example/app.bsky.feed.post/3n46z6k2wc72s`. It names the
    record but not a particular version of it.
    See the [AT URI scheme](https://atproto.com/specs/at-uri-scheme).

**CID (content identifier)**
:   A hash of one exact version of a record. Editing a post produces a new CID.
    Labels in this project carry the CID, so a label applies to the version
    that was classified. See the [data model](https://atproto.com/specs/data-model).

**Jetstream**
:   A Bluesky service that streams network events as JSON over a WebSocket.
    The reader connects to the public instances listed in `reader.endpoints`
    of `config/pipeline.json` and asks only for `app.bsky.feed.post` events.

**Cursor**
:   Jetstream's `time_us` value: the event time in microseconds. The reader
    stores the cursor of the last event it handled so it can resume from that
    point after a disconnect or restart.

**App view**
:   The Bluesky service that assembles feeds and posts for clients. When a
    client tells it which labelers the user subscribes to, it adds those
    labelers' labels to what it returns. See the
    [label specification](https://atproto.com/specs/label).

## Labels and moderation

**Label**
:   A small signed statement from a labeler about an account or record. Its
    fields include the source DID (`src`), subject (`uri`, optionally `cid`),
    value (`val`), and creation time (`cts`). See the
    [label specification](https://atproto.com/specs/label).

**Label value**
:   The `val` of a label. This project publishes one value: `spoiler`.

**Negation**
:   A label with `neg: true`. It retracts an earlier label with the same
    source, subject, and value. Correcting a label in Ozone produces one.

**Labeler**
:   An account and service that publishes labels. Its
    `app.bsky.labeler.service` record lists the values it offers and how
    clients should display them. This project's labeler is
    `210-spoilerlabel-1.bsky.social`; see [The spoiler label](spoiler-label.md).

**Ozone**
:   Bluesky's open-source moderation service, used here as the labeler service.
    It records moderation events, signs labels, and serves them. See
    [using Ozone](https://atproto.com/guides/using-ozone) and the
    [Ozone repository](https://github.com/bluesky-social/ozone).

**Moderator**
:   An Ozone team role that may apply labels. The account the publisher signs
    in as must have this role; Ozone rejects label events from triage members.

**Moderation event and `externalId`**
:   The publisher sends Ozone a `tools.ozone.moderation.emitEvent` request
    containing a label event. Its `externalId` is the label job ID. Ozone
    answers a repeat with the same `externalId` for the same subject with
    `DuplicateExternalId`, which the publisher treats as already published.

**Subscriber**
:   A Bluesky user who subscribes to the labeler and chooses how its `spoiler`
    label is shown: warn, hide, or off. Only subscribers see this labeler's
    labels. See [Subscribe to spoiler protection](subscription.md).

**App password**
:   A separate password that a Bluesky account creates for one app. It can be
    revoked without changing the account password. The publisher and the live
    test sign in with app passwords, never with account passwords.

## The pipeline

**Coordinator**
:   `coordinator.py`, the single entry point. It validates configuration,
    prepares the queues, starts every other process, restarts failed workers,
    and shuts everything down together.

**Reader**
:   The process that receives Jetstream events, keeps new posts, and saves them
    in the post queue. Exactly one reader runs.

**Detector worker**
:   A process that takes posts from the post queue, checks their text against
    the configured spoiler tags, and hands matching posts to the label queue.

**Publisher worker**
:   A process that takes label jobs from the label queue and publishes them, or
    simulates publishing in dry-run mode.

**Metrics gateway and dashboard**
:   The gateway samples queue statistics and serves them, with the dashboard
    page, on a loopback address (by default `http://127.0.0.1:8765/`). It is
    never public.

**Spoiler tag**
:   A word or phrase in `config/spoiler_tags.json`. A post whose text contains
    any tag as a whole word, ignoring case, is a positive detection.

**Dry run, controlled, and unrestricted**
:   The three values of `publishers.mode`. `dry-run`, the default, prints and
    acknowledges simulated labels without contacting any service.
    `controlled` publishes real labels only for the authors in
    `publishers.author_dids`. `unrestricted` publishes real labels for any
    author. "Live" in these docs means `controlled` or `unrestricted`.

**Author allowlist**
:   A list of author DIDs. `reader.author_dids` limits which posts the reader
    accepts; `publishers.author_dids` limits which labels a controlled
    publisher sends. They are separate checks.

**Publisher halt**
:   When the publisher cannot sign in or is not authorized, it stops with exit
    code 78 (rejected) or 79 (sign-in rate limited). The coordinator stops only
    the publisher group and does not restart it; posts keep flowing into the
    label queue.

## Queues and delivery

**Queue and job**
:   The post queue and label queue are SQLite databases that hold work between
    processes. Each item is a job with a deterministic ID. A post job's ID
    comes from the event's position in the stream (stream ID, sequence, and
    operation index). A label job's ID comes from the post URI, CID, and label
    value, so detecting the same post version again yields the same label job.

**Shard**
:   One of several SQLite files that together make up a queue. Jobs are spread
    across shards by job ID so workers can write in parallel.

**Rectification**
:   The coordinator's startup step that rebuilds the queues to match the
    configured shard counts while keeping all pending work and history.

**Claim and lease**
:   A worker claims jobs to work on them. The claim is a lease that expires
    after a set time, so a job held by a crashed worker becomes available
    again.

**Claim token**
:   A fresh value issued with each label job claim. Completing the job requires
    the token, which stops a worker whose lease expired from completing work
    that another worker now holds.

**Acknowledgement**
:   Marking a job as done, which removes it from the queue. A post is
    acknowledged after classification; a label job is acknowledged after
    publication succeeds.

**Retry and dead letter**
:   A failed job is retried after a delay. After too many attempts, or after a
    failure that retrying cannot fix, it becomes a dead job and is no longer
    processed.

**At-least-once delivery**
:   A job may be delivered more than once, for example after a crash. The
    pipeline relies on deterministic job IDs and Ozone's `externalId` check so
    a repeat does not create a second label.

## Hosting

**Azure VM**
:   The temporary Ubuntu virtual machine in Microsoft Azure that hosted Ozone
    and the pipeline for the demo. See [Azure deployment](deployment/index.md).

**systemd**
:   The Linux service manager. It runs the pipeline as
    `spoiler-pipeline.service`.

**Docker Compose**
:   The tool that runs Ozone and its PostgreSQL database as containers on the
    VM.

**Caddy**
:   The web server that accepts public HTTPS requests on the VM and forwards
    them to Ozone.

**SSH tunnel**
:   A forwarded port over an SSH connection. Teammates use one to open the
    VM's loopback-only dashboard in their own browser.
