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
