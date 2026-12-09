# The spoiler label

The labeler offers exactly one label, `spoiler`, for spoilers across all kinds
of entertainment. One broad label keeps the first version simple for both the
detector and subscribers; topic-specific labels are not part of the MVP.
Terms such as labeler and DID are defined in the [glossary](glossary.md).

## The published definition

A labeler describes its labels in a public `app.bsky.labeler.service` record:
`policies.labelValues` lists the values it uses, and
`policies.labelValueDefinitions` tells clients how to name and display each
one. Bluesky clients read this record, so it determines what subscribers see
in their moderation settings. See [Creating a labeler](https://atproto.com/guides/creating-a-labeler)
and [label behavior](https://atproto.com/guides/labels).

| Field | Published value | What it means |
| --- | --- | --- |
| `identifier` | `spoiler` | The label value the publisher sends and Ozone issues. |
| Locale name (`en`) | **Spoiler** | The name subscribers see. |
| Locale description (`en`) | "May reveal important details about a story, game, event, or other entertainment." | The explanation shown with the label. |
| `blurs` | `content` | Covers the post content, including text, rather than only media. |
| `severity` | `inform` | A neutral notice rather than an alert. |
| `defaultSetting` | `warn` | Subscribers get a warning unless they choose otherwise. |
| `adultOnly` | `false` | Not restricted to adult-content settings. |

The rationale: cover post content with a neutral warning by default, and let
each subscriber choose to warn, hide, or ignore where their client supports it.

### Observed record (2026-12-09)

At 2026-12-09T05:58:45Z, an unauthenticated read-only request returned the
values above for the labeler `210-spoilerlabel-1.bsky.social`
(`did:plc:4yghks6ix2pdfkxwir4xl6ol`):

```shell
curl 'https://public.api.bsky.app/xrpc/app.bsky.labeler.getServices?dids=did:plc:4yghks6ix2pdfkxwir4xl6ol&detailed=true'
```

| Response field | Observed value |
| --- | --- |
| Record URI | `at://did:plc:4yghks6ix2pdfkxwir4xl6ol/app.bsky.labeler.service/self` |
| Record CID | `bafyreicr4ry7gt7wrwbhogomfb6se7son66zjx2l7pc772cdz4mjl6euii` |
| `policies.labelValues` | `["spoiler"]` |
| `identifier` | `spoiler` |
| `defaultSetting` | `warn` |
| Locale name | `Spoiler` (`lang: en`) |
| `indexedAt` | `2026-12-03T00:29:53.259Z` |

`indexedAt` is when Bluesky's app view indexed this version of the record. This
is a dated observation; the record can be changed by the labeler account.

## What is needed to run it

- A dedicated labeler account and service identity, a publicly reachable
  labeler service, and secure signing credentials.
- A labeler service such as [Ozone](https://atproto.com/guides/using-ozone),
  separate from the Python pipeline. The demo's setup is described in
  [Azure deployment](deployment/index.md).
- A publisher that sends a `spoiler` label for the target post URI and CID; see
  [how labeling works](ozone/ozone-system-overview.md).

## How the pipeline publishes it

- The publisher emits `tools.ozone.moderation.emitEvent` with a `modEventLabel`
  (`createLabelVals: ["spoiler"]`) on the post's `com.atproto.repo.strongRef`
  (URI and CID), proxied through the authorized moderator account's PDS. That
  account needs Ozone's moderator role.
- The label value comes from `label_value` in `config/spoiler_tags.json`. The
  coordinator refuses live publishing unless it matches `^[a-z-]+$` and is at
  most 128 bytes.
- Configuration, credentials, failure handling, and idempotency are in
  [Live label publishing](operations.md#live-label-publishing).
- A re-emitted identical label is upserted by Ozone on `(src, uri, cid, val)`:
  one label remains, with a new id, `cts`, and signature.

## What has been observed

A temporary Ozone deployment issued real labels in controlled tests, and
operators observed subscriber display and label correction. See the
[Ozone publication evidence](ozone/ozone-publication-evidence.md) and the
[deployed live test](deployment/deployment-live-test.md). These observations
do not guarantee current availability or verify every client and preference.

The separate [subscription guide](subscription.md) records a web-client
observation. The **Hide** preference was not tested in that check; its behavior
remains tracked in [issue #21](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/21).
