# Evidence index

Automated tests show the code behaves as designed against simulated services.
Some questions can only be answered against the real network: does Jetstream
deliver our posts, does Ozone accept our label events, does a subscriber see a
warning. For those, the team ran controlled experiments and recorded what they
observed, with the date, the commit, and the limits of each observation.

This page lists those records, what each one shows, and what it does not.
Every record is a dated observation of a temporary service: it is not evidence
that the service is available now or behaves the same today.

## Records

| Date (UTC) | Record | What it shows | What it does not show |
| --- | --- | --- | --- |
| 2026-12-02 | [Public Jetstream intake](automatic-detection-evidence.md#public-jetstream-intake) | 100 real Jetstream messages were received, and the 60 accepted posts were classified and acknowledged with dry-run publishers (commit `4db7bb7`). | Positive detections (the sample had none) or real labels. |
| Not dated | [Focused recovery regression](automatic-detection-evidence.md#focused-recovery-regression) and following sections | Detector handoff survives classifier errors, failed writes, stale claims, and worker crashes without losing or duplicating labels (commit `0c9ed25`, PR #57). | Anything about live services; these are local tests. |
| Not dated | [Scheduled rule evidence](scheduled-rules-evidence.md) | Scheduled rules pass controlled-clock tests at both window boundaries, across retries, replay, rectification, and a coordinator restart, and the full CI gate passed (measurement source `f8687e9`). A supplementary run with a scheduled rule published all 250 events at 92.7 events/s, which is informational, not a gate. | Live posts or a live labeler; nothing in it used real services. The report was written before PR #85 merged, so its references to a draft PR and an open issue describe that time. |
| 2026-12-05 | [Ozone publication evidence](ozone/ozone-publication-evidence.md) | A replayed post got a real label; duplicate delivery, a lost response, and a publisher restart left one label; a manual correction negated it (commit `483c260`). | Live Jetstream ingestion; the input was a file. |
| 2026-12-08 | [Subscription check](subscription.md#tested-behavior-and-limitations) | A subscriber with **Warn** saw a **Spoiler** badge on a labeled post in Bluesky web, and the badge was gone after unsubscribing. | The **Hide** preference, other clients, or a covered post. |
| 2026-12-08 | [Deployed demo evidence](deployment/deployment-live-test.md#observed-demo-evidence-2026-12-08) | On the Azure VM, the pipeline processed an approved-author post, survived rollback and a reboot, and in controlled mode published a real label. | Capacity, or a tested backup and restore. |
| 2026-12-08 | [Automated controlled live test](deployment/deployment-live-test.md#observed-automated-run-2026-12-08) | `spoiler-live-test` reported `verified`: an approved author's post was labeled on its exact CID, and an unapproved author's matching post stayed unlabeled for 124.45 seconds. | The publisher's own author guard (the reader filtered first), or a live detector negative. |
| 2026-12-09 | [Published label definition](spoiler-label.md#observed-record-2026-12-09) | The public labeler record defines `spoiler` with name **Spoiler** and default setting `warn`. | How every client renders it. |

The deployed release for the 2026-12-08 records was commit `d8b93ed`. That
commit, and the live-test checkout `b51e55a`, are not in this repository's
fetched history; see the [roadmap](roadmap.md#unverified-items).

## How to read a record

- **Dated.** A record describes one moment. Services, configuration, and
  deployed code change afterwards.
- **Bounded.** A negative observation ("no label appeared") covers only the
  time watched. A failed lookup or a timeout is inconclusive, never a negative.
- **Scoped.** Each record states what it did not exercise. Read that part
  before citing the record as proof of something.
- **Commit-specific.** A later commit is not covered unless it was tested
  again.

## How to add a record

When you run a controlled check against a real service, record it in the page
for that area, and add a row here. Include:

- the UTC date and time, and the commit (and deployed release, if different);
- the exact command, with placeholders for anything private;
- the configuration and rules in effect, or their SHA-256 hashes;
- what was observed, with public identifiers such as post URIs and CIDs;
- what the run did not cover, and anything inconclusive.

Never record passwords, app passwords, tokens, keys, or the contents of
credential files. Once a record is merged, do not rewrite what was observed;
add a new dated record instead.
