# Ozone publication evidence

## Controlled publication on 2026-12-05

A controlled JSON Lines replay exercised the integration branch at commit
`483c260` against the team's Azure-hosted Ozone service. The replay contained
one new post owned by the tester, used temporary post and label queues, and
selected the live publisher explicitly. The coordinator reported one accepted
post and drained both queues without a publisher halt.

The integrated Ozone client authenticated through the labeler account's PDS
with an app password. The operator confirmed that a separate subscribed Bluesky
account displayed the spoiler warning on the [controlled test post](https://bsky.app/profile/raulrazo.bsky.social/post/3n3xfepqx3k2l).

An independent `com.atproto.label.queryLabels` request to the labeler service
returned one matching label with these fields:

| Field | Observed value |
| --- | --- |
| Source DID | `did:plc:4yghks6ix2pdfkxwir4xl6ol` |
| Post URI | `at://did:plc:gunl6zjtp3oqqufz6tqjp6e2/app.bsky.feed.post/3n3xfepqx3k2l` |
| Post CID | `bafyreidtibiwf5g6y5k4bmqbstnfa4uqbv3hmn7p5hpgwlsa3jjhje5ksu` |
| Label value | `spoiler` |
| Created | `2026-12-05T22:55:11.654Z` |

The Azure service is temporary and this is a dated observation, not a guarantee
that the service or post will remain available. No credentials are included in
this evidence.

## Scope and remaining checks

The replay exercised the reader, detector, queues, publisher worker, integrated
PDS-proxied client, and Ozone. The input was a file, so this test did not
exercise live Jetstream ingestion. It also did not test duplicate delivery,
recovery after a lost response, or removing an incorrect label. Those remain
separate checks for issue #5. The subscriber display was confirmed by the
operator; the public query above verifies the service label fields separately.
