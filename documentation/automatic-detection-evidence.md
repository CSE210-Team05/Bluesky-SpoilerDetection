# Automatic detection verification

Issue [#18](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/18)
ends at automatic classification and durable label enqueue. The public smoke
check uses dry-run publishers; it does not establish live label distribution.

## Public Jetstream intake

On December 2, 2026 at 22:43 UTC, source commit
`4db7bb75caf448d5c802361fd124255b66c1cb57` ran on Ubuntu with Python 3.12.3:

```shell
python tests/jetstream_smoke.py --commit 4db7bb75caf448d5c802361fd124255b66c1cb57 --timeout 60
```

The harness invoked `python coordinator.py --config <temporary-config.json>
--max-events 100`. Both queue types had two temporary shards, with two detector
and two dry-run publisher workers. Metrics and browser opening were disabled.
The normalized startup rules were `tags: ["spoiler"]`, `label_value: "spoiler"`,
and `version: "keyword-v1"`. Rules remained unchanged during the run. The active
pipeline's four public Jetstream endpoints were retained, starting with
`wss://jetstream1.us-west.bsky.network/subscribe`.

| Observation | Result |
| --- | --- |
| Jetstream messages received | 100 |
| Accepted unique posts | 60 |
| Source acknowledgements | 60 |
| Invalid messages | 0 |
| Positive labels enqueued / dry-run published | 0 / 0 |
| Available / leased / dead jobs, both queues | 0 / 0 / 0 |
| Natural coordinator exit | 0 after reader message limit |
| Elapsed time / wall-clock bound | 1.785 / 60 seconds |
| Unexpected component failures | None |
| Owned descendants after cleanup | Stopped |

This sample proves real intake and automatic classification; it contained no
matching keyword. Controlled replay and WebSocket fixtures separately prove
positive decisions and exact durable label identities. An empty queue alone
does not establish success: the harness also checks accepted and acknowledged
lifetime counters through the owning interfaces. Timeout, unavailable intake,
or no accepted posts is reported as unverified.

Only aggregate evidence is retained here. Live text, user identifiers, databases,
and raw logs are not committed. All databases and raw logs used by the harness
are temporary; existing `data/` state is untouched.

## Focused recovery regression

The focused recovery cases ran on Ubuntu/Python 3.12.3 against the source tree
committed as `0c9ed257e7704d0c27119495f024c62c4cf1796b`, merged in
[PR #57](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/pull/57):

```shell
python -m pytest tests/test_pipeline.py -k "stale_claim or mixed_classifier_failure or failed_handoff or expired_claim or async_old or abrupt_worker"
```

All 12 selected cases passed. Before the fix, both same-ID stale-claim cases
failed: the old attempt could acknowledge or retry its replacement's lease.
Different-ID cases already rejected stale operations. Post completion/retry
now require the captured attempt count and an unexpired lease; the handoff
adapter forwards that count. The existing schema and logical identities remain
unchanged. Direct post-queue clients must supply `attempt_count`.

| Synthetic failure | Expected and observed durable outcome |
| --- | --- |
| One classifier exception in a three-item mixed batch | Positive and negative complete; failed item retries once and becomes one dead job at its two-attempt limit, with no label. |
| Label enqueue raises before commit | Source retries with no durable label; recreated worker completes it with one label. |
| Source acknowledgement fails after commit | Label survives; source redelivery attempts the same label ID again and completes with one logical label. |
| Same-ID or different-ID reclaim | Old acknowledgement and retry reject the replacement lease; its captured attempt can complete it. |
| Expiry before reclaim | Completion and retry reject at the lease boundary; reclaim increments the attempt count. |
| Old asynchronous completion blocked across same-ID reclaim | Old completion cannot acknowledge or retry the replacement; positive label remains durable. |
| Forced death before label commit | No label exists at the barrier; restart/reclaim creates one and completes the source. |
| Forced death after commit, before source acknowledgement | One label exists at the barrier; restart/reclaim preserves it and completes the source. |

Crash checks use spawned workers with fresh queue instances and pipe barriers.
They kill the worker without `close` or `flush`, verify process death, then
restart/reclaim. Graceful worker recreation is tested separately. Blocked
thread writers are released in `finally` before flushing. Clocks control
leases/retries; no long sleeps establish those boundaries. Queue observations
use owning public interfaces, and all inputs and databases are synthetic.
