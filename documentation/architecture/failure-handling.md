# Failure handling

This page explains how the pipeline responds when part of it fails. The
general approach: keep work durable, retry what might succeed later, stop
what cannot, and never let one stage's failure lose another stage's results.
Operator steps are in [Troubleshooting](../operations/troubleshooting.md).

## Process failures

| What fails | What happens | Why |
| --- | --- | --- |
| A detector worker exits | Restarted after `supervision.restart_delay_seconds`. Its leased post jobs become available again when their leases expire. | Detectors hold no state of their own, so a restart is always safe. |
| A publisher worker exits with an ordinary error | Restarted the same way. Its leased label jobs return when their leases expire. | Same as detectors. |
| A detector or publisher exceeds `supervision.max_restarts` | The coordinator stops the whole pipeline. | A worker that keeps crashing points to a problem a restart will not fix. |
| A publisher exits with 78 or 79 (a publisher halt) | The coordinator stops only the publisher group and does not restart it. The reader and detectors keep running and positive results accumulate in the label queue. | A credential or account problem would otherwise cause a login loop. |
| The reader exits with an error | The coordinator stops the whole pipeline. | The reader owns the stream cursor; running two readers, or restarting one blindly, could misorder checkpoints. |
| The reader exits cleanly | Normal end of a finite input. The coordinator waits for the queues to drain, then stops. | |
| The metrics gateway exits | The coordinator stops the whole pipeline. | The gateway is marked critical; a silent dashboard would hide problems. |
| The coordinator itself is killed | Its children are no longer supervised and may keep running; make sure they have stopped before starting again. Under systemd, `KillMode=mixed` stops the remaining processes in the service. On the next start, rectification turns stale leases back into pending work. | Queues are durable; leases held by stopped workers are recovered. |

When the coordinator stops the pipeline it returns a non-zero status. On the
Azure VM, systemd then decides whether to restart the service; see
[Azure deployment](../deployment/index.md).

## Source failures

The reader reconnects from its last committed cursor with exponential backoff
(1 to 30 seconds), rotating through the endpoints in `reader.endpoints`. A
connection that stays open but delivers no events for
`reader.idle_timeout_seconds` is treated as stalled and replaced. Events are
never lost during an outage as long as Jetstream still retains them when the
reader reconnects. Jetstream's retention window is not configured or recorded
in this repository.

## Detection failures

If classification raises an error for a post, for example because a detector
with schedules received a post with no valid evaluation time, the detector
retries that post after 5 seconds. On the fifth failed attempt the post job
becomes dead and is never claimed again. Other posts in the batch continue
normally.

## Publication failures

The publisher classifies every failed request and picks a queue operation for
it. The classes are defined in `label_publisher/errors.py`; the response
table, which operators also use, is in
[Operations: failure handling](../operations.md#failure-handling). In short:

| Failure class | Examples | Queue effect | Spends an attempt? |
| --- | --- | --- | --- |
| Success | 2xx, `DuplicateExternalId` | Acknowledge | Not applicable |
| Rate limited | HTTP 429 on a label request | Release after `Retry-After`, capped at `publishers.retry_max_seconds` | No |
| Transient | Timeout, connection error, 500, 502, 503, 504 | Exponential backoff; dead after `publishers.max_attempts` | Yes |
| Permanent | `SubjectHasAction`, 501, other 4xx | Dead immediately; reason stored in `last_error` | Yes |
| Publisher halt | 401, 403, 404, redirect, rejected login (exit 78); 429 on login (exit 79) | Release claimed jobs and exit | No |

Errors are matched by the XRPC `error` name, then by HTTP status, never by
message text, because message text is not a stable contract. Service error
text is redacted before it is printed or stored.

Why distinguish these classes? A rate limit or a broken credential is not the
job's fault: charging an attempt would dead-letter good labels during an
outage. A permanent rejection will never succeed, so retrying wastes requests
against a limited account.

## What a halt looks like

After a publisher halt the dashboard shows a **Label publishing is stopped**
banner with the component, exit code, and reason, read from the coordinator's
supervision status file. The label backlog stays queued. Fix the cause and
restart the coordinator to resume publishing. A finite replay in this state
exits with the halt code once detection has drained.

## Dead jobs

Dead jobs remain in their shard for inspection and are counted on the
dashboard. There is currently no supported command to list, requeue, or purge
them. See [Decisions and open questions](decisions.md).
