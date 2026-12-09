# Sharding and storage

Both queues are SQLite databases on local disk. SQLite allows only one writer
per database at a time, so with dozens of workers a single file becomes a
bottleneck. Each queue is therefore split into **shards**: independent
database files that can be written concurrently. The shard counts are set by
`databases.post_shards` and `databases.label_shards` in
`config/pipeline.json`.

## Routing work to shards

| Queue | Who writes | How a job picks its shard | Who reads |
| --- | --- | --- | --- |
| Post queue | The reader | Stable hash of the post job ID | Detector `i` reads post shard `i mod post_shards` |
| Label queue | Every detector | Stable hash of the label job ID | Publisher `i` reads label shard `i mod label_shards` |

Because routing uses the deterministic job ID, the same job always lands on
the same shard, which keeps duplicate inserts harmless. The coordinator
refuses a configuration with more post shards than detectors, or more label
shards than publishers, because a shard without a consumer would never drain.

The stream cursor is stored in the shard that receives each event, and the
reader resumes from the highest cursor across all post shards.

## Files on disk

`databases.posts` and `databases.labels` name a **base path**, such as
`data/posts.sqlite3`. The shard files live beside it:

- `<base>.shards/generation-<id>/shard-NNN.sqlite3`: the current shards;
- `<base>.shards.json`: the manifest that lists which generation is current;
- `<base>.lock`: the coordinator's advisory lock.

Each shard uses WAL mode, a busy timeout, `FULL` synchronization, and short
transactions. Each writing queue instance also keeps one idle connection open
(a WAL anchor) so finishing a short operation does not checkpoint the whole
write-ahead log. These connections are process-local: every worker opens its
own queues rather than inheriting connections from the coordinator.

## Rectification: changing shard counts safely

Before any worker starts, the coordinator **rectifies** each queue to the
configured shard count:

1. It builds a new generation of shard files in a temporary directory.
2. It copies everything that must survive into the new layout: active and
   dead jobs, aggregate counters, metric buckets, stream cursor and stream
   health for posts, and recent spoiler history and published-label
   idempotency records for labels. Each job keeps its original intake
   timestamp, which scheduled detection depends on.
3. Leases held by the stopped generation become pending work again, because
   their workers no longer exist.
4. Only after every new shard has committed does it atomically replace the
   manifest to point at the new generation. Older generations are deleted
   afterward.

If anything fails before the manifest switch, the previous generation is left
untouched. Changing a shard count therefore reshards the existing backlog
instead of starting an empty queue next to it. The same process upgrades
older single-file databases.

## Why SQLite and why local disk

SQLite keeps the system to one process tree with no broker to install or
operate, and its transactions are what make the cursor checkpoint and the
positive handoff safe. Its locking depends on the filesystem, which is why
the databases must be on local disk: network filesystems do not reliably
provide the locks WAL mode needs.

The queue locks taken by the coordinator rely on `fcntl`, which is available
on Linux and macOS. Other systems fail startup instead of running without the
protection. Older code versions and directly started workers do not take
these locks, so stop every pipeline process before upgrading, and never
delete lock files while a coordinator may be running.

WAL mode, short transactions, indexes on claimable jobs, and bounded worker
buffers reduce contention, but SQLite still has limits. Check the
[throughput gate](../quality-gates.md) before raising production load.

Whether a dedicated broker is ever needed is an open question; see
[Decisions and open questions](decisions.md).
