# Architecture overview

The pipeline reads new Bluesky posts from Jetstream, decides whether each one
looks like a spoiler, and publishes a `spoiler` label for the ones that do. This
section explains how it is built and why. It is written for developers who
need to change the code; operators may prefer [Operations](../operations.md).
Terms such as DID, CID, and lease are defined in the [glossary](../glossary.md).

## Design goals

A few requirements shape almost every decision in the code:

- **Never lose a positive result.** A post that matched a spoiler tag must end
  up labeled even if a process crashes or a service is down. So work is stored
  in durable queues between stages, and a stage hands work on before it marks
  its own work done.
- **Tolerate repeats instead of preventing them.** Preventing every duplicate
  across crashes is hard; making duplicates harmless is easier. Delivery is
  therefore at least once, and every job has a deterministic ID so a repeat
  is recognized as the same logical job.
- **Keep each stage independent.** Reading the stream, classifying posts, and
  publishing labels run in separate processes with queues between them, so a
  slow or failing stage builds a backlog instead of stopping the others.
- **Stay simple to run.** One command starts everything. The queues are SQLite
  files on local disk rather than an external broker, which is enough for the
  demo's load and has no extra service to operate.
- **Keep runtime data private.** The dashboard listens only on loopback and is
  never published.

## How work flows

```mermaid
flowchart TB
    J[Bluesky Jetstream] -->|post-create events| R[Reader]
    R -->|save post and cursor together| PQ[(Post queue<br/>SQLite shards)]
    PQ -->|claim| D[Detector workers]
    D -->|positive results only| LQ[(Label queue<br/>SQLite shards)]
    LQ -->|claim| P[Publisher workers]
    P -->|emitEvent, or print in dry run| O[Ozone labeler]
    PQ -.->|read-only counters| G[Metrics gateway]
    LQ -.->|read-only counters| G
    G -->|loopback HTTP| B[Dashboard in a local browser]
```

Solid arrows carry work; dotted arrows are read-only metrics. In order:

1. The **reader** receives events from Jetstream and keeps only new
   `app.bsky.feed.post` records.
2. In one transaction it saves each accepted post as a job in the **post
   queue** and advances its stored stream cursor.
3. A **detector worker** claims post jobs and classifies their text.
4. A negative result is acknowledged and discarded.
5. A positive result is written to the **label queue** with the post's URI
   and CID. Only after that write is durable is the post job acknowledged.
6. A **publisher worker** claims label jobs and publishes the CID-scoped
   label, or simulates it in dry-run mode.
7. The publisher acknowledges the label job only after publication succeeds.
8. The **metrics gateway** samples aggregate counters from both queues and
   serves them, with the dashboard page, on a loopback address.

The **coordinator** starts and supervises all of these processes; nobody
starts a component by hand.

## Architectural rules

These rules keep the guarantees above true as the code changes:

- The coordinator is the single operational entry point and owns every child
  process's lifecycle.
- Each capability has a public interface module. Its `*_core` directory is
  private: code outside the interface does not import from it.
- Each interface owns its SQLite schema and is the only supported route into
  that database. Other components never issue SQL against it.
- The reader, detectors, and publishers run as independent processes.
  Detectors and publishers are pools of competing consumers: each job goes to
  one worker, not to all of them.
- Exactly one reader is active. There is no standby reader; queue locks stop a
  second coordinator from sharing the same queues.
- Queue delivery is at least once, so every consumer must be idempotent.
- Updates and deletes are outside the pipeline; only post creates are
  processed.
- SQLite databases live on local disk, never on a network filesystem.
- Metrics collection never blocks processing, and the gateway never writes to
  the queue databases.
- The metrics snapshot contains no secrets or write operations. It is not free
  of user data: its recent-spoiler history includes post text and post URIs,
  which contain the author's DID. That is why the dashboard stays on loopback.
- Data crossing a boundary uses an explicit shared contract, such as
  `PostJob`, `LabelJob`, or `SpoilerItem`, rather than implementation objects.

## Repository layout

```text
.
|-- coordinator.py              entry point and process supervisor
|-- live_verification.py        explicit controlled live test (spoiler-live-test)
|-- config/
|   |-- pipeline.json           runtime configuration
|   |-- spoiler_tags.json       detector rules
|   `-- performance.json        throughput gate
|-- Bluesky_interface/
|   |-- post_fetcher_interface.py   post queue, cursor, stream health
|   `-- post_fetcher_core/
|       `-- post_fetcher.py         reader process
|-- spoiler_interface/
|   |-- rules.py                    tag-file parser shared by coordinator and detectors
|   |-- spoiler_interface.py        detector handoff, label queue, recent spoilers
|   `-- spoiler_core/
|       `-- spoiler_detector.py     classification and detector worker loop
|-- label_publisher/
|   |-- publisher.py            publisher worker
|   |-- ozone_client.py         live Ozone client
|   `-- errors.py               failure classes and halt exit codes
|-- metrics/
|   |-- gateway.py              loopback HTTP gateway
|   `-- snapshot.py             read-only aggregate snapshot
|-- docs/                       dashboard page served by the gateway
|-- documentation/              this site (MkDocs source)
|-- benchmarks/                 throughput workloads
|-- deploy/                     systemd unit for the Azure deployment
`-- tests/                      unit, integration, performance, and browser tests
```

Note the two similar names: `docs/` holds the live dashboard's HTML, CSS, and
JavaScript, while `documentation/` holds this site.

## In this section

- [Components and processes](components.md): what each process does and owns.
- [Delivery guarantees](delivery.md): queues, leases, retries, and idempotency.
- [Sharding and storage](storage.md): how the SQLite queues are laid out.
- [Detection rules](detection.md): how a post is classified.
- [Failure handling](failure-handling.md): what happens when something breaks.
- [Metrics and dashboard](observability.md): what is measured and how.
- [Decisions and open questions](decisions.md): what has been decided and what
  has not.
