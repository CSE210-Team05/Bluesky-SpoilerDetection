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
- A service implementation to choose and configure; [Ozone](https://atproto.com/guides/using-ozone) is one option, not a required replacement for the existing Python pipeline.
- Separate post-labeling work: publish a `spoiler` label referencing the target post's AT URI and, when appropriate, CID; see [issue #5](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/5).

## How does the pipeline publish it?

- The publisher emits `tools.ozone.moderation.emitEvent` with a `modEventLabel` (`createLabelVals: ["spoiler"]`) on the post's `com.atproto.repo.strongRef` (URI + CID), proxied through the labeler bot account's PDS. The bot account needs Ozone's moderator role.
- Configuration, credentials, failure handling, and idempotency are in [Live label publishing](operations.md#live-label-publishing).
- A re-emitted identical label is upserted by Ozone on `(src, uri, cid, val)`: one label remains, with a new id, `cts`, and signature.

## What remains to be verified?

- Service implementation, hosting, identity setup, and the proposed label settings.
- With separate controlled accounts: subscribe, choose a setting, label a test post, and observe warning and hiding behavior in Bluesky.
- Correction and negation workflow for an incorrect label; actual client behavior and availability may vary.
