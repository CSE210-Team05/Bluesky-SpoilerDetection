# Ozone publication evidence

These observations were recorded against the temporary Ozone service on
December 5, 2026. They explain what was observed in controlled tests; they do
not establish the current service state.

| Experiment | Observation | Boundary |
| --- | --- | --- |
| Controlled publication | A replayed post received a matching label and a subscriber saw a warning | The post came from a file, not live Jetstream |
| Duplicate delivery | Repeating the same job left one matching public label | A direct repeat did not simulate a lost response or restart |
| Lost response | After a simulated response loss, retry acknowledged one job and the public query showed one label | The retry was immediate; no worker restart was tested |
| Publisher restart | After a test-induced termination, a replacement worker acknowledged the job and the public label remained unchanged | This was one injected failure, not every possible crash |
| Correction | An operator removed a label and observed the warning disappear | This was a manual UI check |

The details below preserve the original evidence. For the later live Jetstream
test on the deployed pipeline, see
[controlled live pipeline test](../deployment/deployment-live-test.md).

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

## Duplicate-delivery check on 2026-12-05

The same controlled post URI, CID, and label value were used to reconstruct
and resend the deterministic job ID through the integrated client. Ozone's
`emitEvent` returned HTTP 400 with `DuplicateExternalId`; the client treated
that response as success. A public label query before and after returned one
matching label with the same creation timestamp and signature digest, so no
change to the published record was observed.

This was a direct repeat request. It did not simulate an actual lost network
response, a queue worker restart, or prove that no event was broadcast on the
subscription stream.

## Lost-response retry on 2026-12-05

A fresh temporary label queue held one job for a separate [controlled test
post](https://bsky.app/profile/raulrazo.bsky.social/post/3n3xgm7ci522q). The
integrated publisher sent the request to the real Ozone service. After Ozone
returned HTTP 200, a test transport discarded that response and reported a
simulated transport failure to the client. The publisher left the job available
for retry: `available=1`, `published_total=0`, and `retried_total=1`.

The next `process_once` call used the same job and client. Ozone returned HTTP
400 `DuplicateExternalId`; the publisher treated it as success and
acknowledged the job: `available=0`, `published_total=1`, and
`retried_total=1`. A public `com.atproto.label.queryLabels` request returned
one `spoiler` label for the expected post URI, CID, and labeler DID.

This exercise used a real service response with a locally simulated response
loss and an immediate retry. It did not restart the worker or observe the label
subscription stream; it does not establish those behaviors.

## Publisher-process restart on 2026-12-05

A fresh temporary label queue held a job for a [controlled test post](https://bsky.app/profile/raulrazo.bsky.social/post/3n3xh3pccl22q). A separate publisher process used the integrated client to send the label to the real Ozone service. A test transport deliberately terminated that process after it received HTTP 200 and before the queue could acknowledge the job. The queue then reported `leased=1`, `published_total=0`, and `dead_lettered_total=0`.

After the lease expired, the test started the normal `label_publisher.publisher` worker in a new process using the same temporary database. That worker claimed and acknowledged the job; the queue reported `available=0`, `leased=0`, `published_total=1`, and `dead_lettered_total=0`. Public label queries before and after the restarted worker ran returned one matching active label with the same creation timestamp and signature digest. An independent query afterward confirmed the expected source DID, post URI, CID, and `spoiler` value.

The first process was stopped at a test-injected point; the replacement was the normal publisher worker. The replacement worker did not report the underlying Ozone response code, and the test did not inspect the subscription stream. The unchanged public record is evidence of the observed result, not proof about every possible crash or concurrent delivery.

## Operator correction on 2026-12-05

The operator corrected the label on the [restart-test post](https://bsky.app/profile/raulrazo.bsky.social/post/3n3xh3pccl22q) using Ozone's **Take Action** panel. The existing `spoiler` chip was deselected in the **Label** action and submitted. Ozone's moderation history showed `Removed: spoiler`.

A public `com.atproto.label.queryLabels` response for the expected source DID, post URI, and CID contained one `spoiler` record with `neg: true`, created at `2026-12-06T00:03:36.855Z`. The operator then confirmed that the warning was absent when viewing the post from a separate subscribed Bluesky account. This is evidence of the UI correction path for this controlled post, not an automated test of correction or a correction command.

## Scope and remaining checks

The replay exercised the reader, detector, queues, publisher worker, integrated
PDS-proxied client, and Ozone. The input was a file, so this test did not
exercise live Jetstream ingestion. Subscriber display and the correction's
visible effect were confirmed by the operator; the public queries above verify
the service label fields separately.

The later [deployed live test](../deployment/deployment-live-test.md#observed-automated-run-2026-12-08)
exercised live Jetstream with an unapproved-author negative control. The
[manual automatic-labeling procedure](../deployment/deployment-automatic-labeling-verification.md)
is a separate test using a same-author nonmatching negative control.
