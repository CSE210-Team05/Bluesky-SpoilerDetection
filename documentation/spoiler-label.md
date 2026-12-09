# MVP spoiler label

## What is the label?

- One custom label for spoilers across entertainment topics; no topic-specific labels in the MVP.
- Identifier: `spoiler`; display name: **Spoiler**.
- Proposed description: “May reveal important details about a story, game, event, or other entertainment.”

## How does the labeler offer it?

- Publish an `app.bsky.labeler.service` record with `spoiler` in `policies.labelValues` and its definition in `policies.labelValueDefinitions`.
- Include the identifier, display name and description in the definition; names and descriptions live in `locales`.
- Use a labeler account and service identity; subscribers choose the labeler, whose identity is the source of its labels. [Creating a labeler](https://atproto.com/guides/creating-a-labeler) · [Subscriptions](https://atproto.com/guides/subscriptions)

## How should it appear?

- Proposed: `blurs: content`, `severity: inform`, `defaultSetting: warn`, `adultOnly: false`.
- Rationale: cover post content, including text, with a neutral warning by default; subscribers can choose warn, hide, or ignore where supported. [Label behavior](https://atproto.com/guides/labels)

## What is needed to set it up?

- A dedicated labeler account, service identity, publicly reachable labeler service, and secure signing credentials.
- A labeler service such as [Ozone](https://atproto.com/guides/using-ozone), separate from the Python pipeline.
- A publisher that sends a `spoiler` label for the target post URI and CID. The controlled demo and its evidence are described in the [system overview](ozone/ozone-system-overview.md).

## How does the pipeline publish it?

- The publisher emits `tools.ozone.moderation.emitEvent` with a `modEventLabel` (`createLabelVals: ["spoiler"]`) on the post's `com.atproto.repo.strongRef` (URI + CID), proxied through the authorized moderator account's PDS. That account needs Ozone's moderator role.
- Configuration, credentials, failure handling, and idempotency are in [Live label publishing](operations.md#live-label-publishing).
- A re-emitted identical label is upserted by Ozone on `(src, uri, cid, val)`: one label remains, with a new id, `cts`, and signature.

## What has been observed?

A temporary Ozone deployment issued real labels in controlled tests, and
operators observed subscriber display and label correction. See the
[Ozone publication evidence](ozone/ozone-publication-evidence.md) and the
[deployed live test](deployment/deployment-live-test.md). These observations
do not guarantee current availability or verify every client and preference.

The separate [subscription guide](subscription.md) records a web-client
observation. The **Hide** preference was not tested in that check; its behavior
remains tracked in [issue #21](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/21).
