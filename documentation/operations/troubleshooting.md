# Troubleshooting

Start from the symptom you see. Each entry says what it usually means, how to
confirm it, and what to do. Background on why the pipeline behaves this way
is in [Failure handling](../architecture/failure-handling.md). Problems
specific to the Azure VM are covered in
[VM access](../deployment/deployment-vm-access.md) and
[Releases and rollback](../deployment/deployment-pipeline.md).

## The coordinator exits immediately

**It printed `[coordinator] <message>` and exited with status 2.** The
configuration failed validation, and nothing was started. The message names
the problem. Common ones:

| Message contains | Cause | Fix |
| --- | --- | --- |
| `pipeline config is missing the ... object` | A required top-level section is missing. | Add it; see the [configuration reference](configuration-reference.md#pipeline-file). |
| `post_shards cannot exceed detectors.workers` (or the label equivalent) | A shard would have no consumer. | Raise the worker count or lower the shard count. |
| `scheduled_rules[N].<field>` | A scheduled rule in the tag file is invalid. | Fix the named field; see [validation](../architecture/detection.md#validation). |
| `detector config must contain a tags array` | The tag file has no top-level `tags` array. | Add `"tags": []` at least. |
| `replace publishers.dry_run with publishers.mode` | The older `dry_run` setting was combined with `mode`, or set to `false`. | Remove `dry_run` and use `mode`. |
| `publishers.author_dids is required in controlled mode` | Controlled mode has no approved authors. | Add `publishers.author_dids`. |
| `live publishing requires environment variable(s)` | A live mode was selected without credentials in the environment. | Set the named variable for the coordinator process; see [Secrets handling](../deployment/secrets.md). |
| `exceeds publishers.live.max_workers` | Too many live publishers. | Lower `publishers.workers` and `databases.label_shards`. |
| `worst-case publish ... must be shorter than publishers.lease_seconds` | A live batch could outlast its lease. | Lower `live.batch_size` or `live.request_timeout_seconds`, or raise `lease_seconds`. |

An error that mentions `reader.author_dids` may come from
`publishers.author_dids`: both lists are checked by the same function, which
always uses the reader's name in its messages.

**It printed `queue lock error: queue lock is already held`.** Another
coordinator is using the same queues. Stop it first. Do not delete the
`.lock` file to get around this: the lock is what stops two pipelines from
corrupting each other's queues.

**It printed `queue locking requires Linux or macOS`.** The pipeline does not
run on other systems.

**It printed `metrics failed during startup` or `did not become ready`.** The
gateway could not start. The usual causes are another program using
`metrics.port`, or `metrics.host` set to an address that is not loopback.
Check the gateway's error output just above.

## The coordinator stops later

**`reader exited with status N`** (with N not 0), or
**`critical component metrics stopped; refusing to run`.** The reader or the
gateway exited, and the coordinator stops everything rather than run without
them. Read the component's own error output above this line.

**`<worker> exceeded restart limit`.** A detector or publisher kept crashing,
more than `supervision.max_restarts` times. Its error output repeats above;
fix the cause and start again.

**`reader finished and queues are drained`.** Normal end of a replay or a
`--max-events` run.

## The dashboard

**The browser did not open.** The coordinator prints the dashboard URL;
open it by hand. On the Azure VM, use the SSH tunnel described in
[VM access](../deployment/deployment-vm-access.md).

**The stream shows *Disconnected* or *Catching up*.** *Disconnected* means the
reader has no open Jetstream connection and is retrying, with backoff, across
`reader.endpoints`. *Catching up* means events are arriving but their source
timestamps are more than `metrics.caught_up_lag_seconds` behind, which is
expected after downtime. Check the machine's network if it stays
disconnected.

**Ingestion is low but the stream is *Up to date*.** Few posts are arriving,
or `reader.author_dids` is filtering most of them out. That is not a fault.

**Post queue depth or oldest-job age keeps rising.** Detectors are not
keeping up. Compare **Detector throughput** with the ingestion rate, not with
the positive-label rate. Consider more detectors and post shards; check the
[throughput gate](../quality-gates.md) first.

**Label queue keeps growing and nothing is published.** Look for the
**Label publishing is stopped** banner (next section). Without a banner,
publishers may be waiting out a rate limit, which releases jobs without
counting attempts; the queue drains when the limit lifts.

**The dashboard shows the wrong tags.** It shows the current content of
`metrics.tag_config`, not what detectors loaded at startup, and never shows
scheduled rules. Make sure `metrics.tag_config` and `detectors.tag_config`
point at the same file, and restart after editing it.

## Publishing has stopped

The banner **Label publishing is stopped** shows a component, an exit code,
and a reason.

- **Exit 78**: the service rejected the publisher's credentials, permission,
  or endpoint (401, 403, 404, a redirect, or a rejected sign-in). Check the
  app password, that the account is an Ozone **moderator**, and
  `publishers.live.pds_url` and `labeler_did`.
- **Exit 79**: sign-in was rate limited. Wait before restarting. Restarting
  repeatedly makes it worse.

Reading and detection continue, and labels wait in the label queue. Fix the
cause, then restart the coordinator to publish the backlog.

## Labels are missing or wrong

**A post that should match was not labeled.**

1. Check that the text matches a tag as a whole word; see the
   [examples](../architecture/detection.md#examples-and-limitations).
2. For a scheduled tag, check the post's intake time, not its creation or
   processing time, against the window in UTC. A post accepted before the
   start is not eligible, even if it was processed later.
3. If you edited the tag file, check that the coordinator was restarted
   afterwards.
4. In `controlled` mode, check that the author is in
   `publishers.author_dids`. Publishers skip other authors and log
   `{"controlled_skipped": N}` for each batch.
5. In `dry-run` mode, nothing is published; the label is only printed.

**A label was published but a user does not see it.** The user must
subscribe to the labeler and choose a preference for spoilers; see
[Subscribe to spoiler protection](../subscription.md).

**A label is wrong.** Correct it in Ozone; see
[Correct a label](../ozone/ozone-operator-runbook.md#6-correct-a-label). The
pipeline will not publish the same label for that post version again.

## Dead jobs

The dashboard highlights a queue row when it holds dead jobs. A dead label
job keeps its last error, which is redacted before it is stored. There is no
supported command yet to list or requeue dead jobs, and the queue databases
should not be edited by hand; see
[Decisions and open questions](../architecture/decisions.md#still-open).
