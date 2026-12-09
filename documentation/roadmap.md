# Roadmap and open items

The rest of this site describes what is on the `main` branch. This page
collects what is not: work in progress on other branches, decisions not yet
made, known limitations, gaps in verification, and claims nobody has been able
to confirm. If you are looking for something to work on, or wondering whether
a feature exists yet, start here.

Issue and branch states change. Check each linked issue for its current state
before relying on this list.

## Work in progress

These features exist only on unmerged branches. Nothing on this site describes
them as available.

| Feature | Issue | Branches | Notes |
| --- | --- | --- | --- |
| Scheduled spoiler rules: keyword rules that apply only within a time window | [#31](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/31) | `31-feat-schedule-spoilers-in-advance` (integration) and `codex/issue-31-step-1-configuration` through `codex/issue-31-step-8-scheduling-evidence` | Changes the detector, its configuration, and the architecture, operations, pipeline, and quality-gate docs. When it merges, the detection rules documentation will be updated. |
| Spoiler preference guidance: how **Warn** and **Hide** behave for subscribers | [#21](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/21) | `feat/hide-or-warn-spoilers` | Adds a preferences page and two screen recordings. The **Hide** setting has not been tested in any merged evidence. |

The branches `TA-features` and `agent-context` are also unmerged. Both are
older than the work above, and their status is not described here.

## Open design questions

These were listed as undecided in the original architecture and remain open
in the code:

- **Reader failover.** Exactly one reader runs, and queue locks stop a second
  coordinator from sharing the queues. There is no standby reader or leader
  election; if the VM stops, ingestion stops until it restarts.
- **Dead jobs.** Jobs that exhaust their retries become dead. The dashboard
  shows how many, and a dead label job keeps its `last_error`, but there is no
  supported way to list, inspect, or requeue dead jobs.
- **Queue capacity limits.** No measured SQLite queue-depth, lock-wait, or
  write-latency threshold has been set for moving to an external queue broker.
- **Correcting labels from the pipeline.** Corrections are made by hand in the
  Ozone web interface. A correction command and better handling of contextual
  false positives are tracked in
  [issue #22](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/22).

## Known limitations

- **Keyword detection.** The detector matches configured words and phrases.
  It labels spoiler-free reviews and unrelated uses such as a car's rear
  spoiler, and misses reveals that contain no configured tag. The default
  rules include common words such as `dies` and `killed`, so false positives
  are expected.
- **Creates only.** The reader processes new posts only. An edited post gets a
  new CID that is never classified, and its existing label stays on the
  original version.
- **Detection retries are fixed.** Detector workers dead-letter a post after
  five attempts; the limit is not configurable in `config/pipeline.json`.
- **Author filtering happens locally.** With `reader.author_dids` set, the
  reader still receives the whole public post stream and discards other
  authors. Jetstream documents a `wantedDids` parameter for server-side
  filtering, which the reader does not use; whether to use it has not been
  evaluated.
- **Small live publisher pool.** Each live publisher signs in separately and
  sign-ins are rate limited, so live mode defaults to one publisher
  (`publishers.live.max_workers`).
- **One shared VM.** Ozone and the pipeline share a temporary VM, its
  resources, and its failure modes. Teammates share one SSH account and key.
  A temporary rule added on 2026-12-08 allows SSH attempts from any IP address.

## Verification gaps

- **No live detector negative in the automated test.** Both automated test
  posts match a spoiler tag, so the live run never classifies a non-matching
  post. Offline tests cover it, and the live-test page has an
  [optional manual step](deployment/deployment-live-test.md#optional-live-detector-negative).
- **No live check before deployment.** The automated live test reads the
  systemd service on the VM, so it can only check code that is already
  deployed. The removed manual procedure could run a candidate commit in a
  temporary coordinator; nothing replaces that today.
- **Publisher author guard is tested offline only.** In the live test the
  reader rejects the unapproved author first, so the publisher's separate
  check never runs against the real service.
- **Subscriber display is manual.** No automated check confirms that a
  subscriber sees a warning.
- **The Hide preference is untested** (see issue #21).
- **Restart and duplicate delivery on the deployed service.** These were
  tested against real Ozone with a file replay on 2026-12-05, not on the
  deployed live-stream pipeline.

## Unverified items

Confirm these with the VM or service owner before relying on them:

- **Deployed code.** The recorded deployment ran release
  `d8b93ed32ed7e7cb427b9a8ff1452c05edc816a5`, and the live test ran from
  checkout `b51e55a4696f2227f78fc9be793879e7bc659439`. Neither commit was found
  in this repository's fetched branches on 2026-12-08. Which commit the VM runs
  now, and whether it includes later `main` changes such as the expanded
  default spoiler word list, is unknown.
- **Backup and restore.** A reboot was observed to recover the services. No
  backup of Ozone's database or signing material has been restored and
  tested.
- **Capacity.** The only deployed measurement is one small controlled run on a
  2 vCPU, 4 GiB VM. Full-feed capacity is unmeasured.
- **Azure credit.** The VM runs on temporary Azure credit. Its expiry date is
  not recorded in these docs.
- **Ozone signing key and admin password locations.** Not recorded; see
  [secrets handling](deployment/secrets.md).
- **The temporary any-IP SSH rule.** Whether it has been removed is not
  recorded.

## Documentation and configuration mismatches

- `config/pipeline.json` still sets the legacy `publishers.dry_run: true`. The
  coordinator accepts it as dry run when `publishers.mode` is absent, but the
  [release guide](deployment/deployment-pipeline.md) tells deployers to replace
  it with `publishers.mode: "dry-run"`. Behavior is the same; the shipped
  default just uses the older form.
