# Automatic labeling verification (US-02)

This procedure verifies issue
[#19](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/19)
end to end: a new post from a controlled test account arrives through **live
public Jetstream**, is classified by the configured rules, and receives a real
`spoiler` label from the project's Ozone labeler. A negative control post from
the same account must receive no label during the observation. Record the
commit, UTC times, counters, label query, subscriber observations, and any
failures or inconclusive checks.

This run creates two public posts and publishes a real label. Its temporary
configuration sets the same test-author DID in both `reader.author_dids`
and `publishers.author_dids`, and uses controlled publishing mode. The
reader filters incoming posts; the publisher independently checks the author
before publication. Controlled mode requires a publisher allowlist, but the
coordinator also supports an explicitly configured unrestricted mode. Do not
use unrestricted mode for this test. See [labeling scope](../operations.md#labeling-scope).

This procedure starts a separate coordinator with fresh temporary databases;
it does not test the already-running VM service. The
[deployed pipeline test](deployment-live-test.md) checks that service with an
unapproved-author negative control. Here the negative comes from the approved
author and tests that a nonmatching post is not labeled. The repository's
`config/pipeline.json` is not changed.

## Before you start

You need:

- A checkout of the commit under test, Python 3.11 or newer, and
  `python -m pip install -r requirements.txt`. Run every command from the
  repository root on macOS or Linux.
- The Ozone service URL, labeler DID, and the moderator account's PDS. The
  values tested for issue #5 are in the
  [operator runbook](../ozone/ozone-operator-runbook.md#1-check-the-service); confirm
  they are current.
- An account authorized in Ozone to apply labels, and an **app password** for
  it. You type it into a hidden prompt; it is never written to a file.
- A **test author account** you control. Its posts are the only ones the
  pipeline will accept.
- A **separate subscriber account** that subscribes to the labeler and sets the
  **Spoiler** label to **Warn**.
- A clock you trust. Record every time in UTC (`date -u`).

Do not run another coordinator at the same time. The temporary configuration
keeps the local dashboard on its configured port, normally `127.0.0.1:8765`.

## 1. Record the commit and rules

```shell
git rev-parse HEAD
git status --short
git diff --exit-code HEAD -- config/spoiler_tags.json && echo "rules unchanged"
```

Record the commit. The tag file must stay unchanged from here until cleanup;
workers load it once at startup (see
[applying rule changes](../operations.md#applying-rule-changes-and-recording-configuration)).

## 2. Prepare a private temporary configuration

```shell
umask 077
export US02_DIR="$(mktemp -d "${TMPDIR:-/tmp}/us02-live.XXXXXX")"
echo "$US02_DIR"
```

The next script asks for the test author's handle or DID and the moderator
account's PDS URL. It does not ask for credentials and does not publish
anything. A handle is resolved with the public
`com.atproto.identity.resolveHandle` query; if that fails, enter the DID
instead. It writes `config-live.json`, `run.json`, and `rules.json` to the
temporary folder, using fresh databases and a fresh `stream_id`, so the reader
starts at the live end of Jetstream instead of resuming an older cursor.

```shell
python - <<'PY'
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

import coordinator
from Bluesky_interface.post_fetcher_interface import normalize_author_dids
from spoiler_interface.spoiler_core.spoiler_detector import load_detector

folder = Path(os.environ['US02_DIR'])
labeler_did = input('Labeler DID [did:plc:4yghks6ix2pdfkxwir4xl6ol]: ').strip() or 'did:plc:4yghks6ix2pdfkxwir4xl6ol'
pds = input('Moderator account PDS URL: ').strip().rstrip('/')
author = input('Test author handle or DID: ').strip().removeprefix('@')
if not author.startswith('did:'):
    query = urlencode({'handle': author})
    with urlopen('https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle?' + query, timeout=20) as response:
        author = json.load(response)['did']
author_dids = sorted(normalize_author_dids([author]))

detector = load_detector('config/spoiler_tags.json')
started = datetime.now(timezone.utc)
stream_id = 'us02-live-' + started.strftime('%Y%m%dT%H%M%SZ')
config = coordinator.load_config('config/pipeline.json')
config['databases'].update(
    posts=str(folder / 'posts.sqlite3'), labels=str(folder / 'labels.sqlite3'),
    post_shards=1, label_shards=1,
)
config['detectors'].update(workers=1, tag_config='config/spoiler_tags.json')
config['publishers'].pop('dry_run', None)
config['publishers'].update(workers=1, mode='controlled', author_dids=author_dids)
config['publishers']['live'] = {'pds_url': pds, 'labeler_did': labeler_did}
config['reader'].update(enabled=True, input=None, max_events=None,
                        stream_id=stream_id, author_dids=author_dids)
config['metrics'].update(open_browser=False, tag_config='config/spoiler_tags.json')
config.setdefault('supervision', {})['status_file'] = str(folder / 'status.json')
path = folder / 'config-live.json'
path.write_text(json.dumps(config, indent=2) + '\n', encoding='utf-8')
coordinator.load_config(path)
coordinator.validate_labeling_scope(config)

rules = {'tags': list(detector.tags), 'label_value': detector.label_value, 'version': detector.version}
(folder / 'rules.json').write_text(json.dumps(rules) + '\n', encoding='utf-8')
run = {'prepared_at': started.isoformat(), 'stream_id': stream_id, 'author_dids': author_dids,
       'labeler_did': labeler_did, 'pds_url': pds}
(folder / 'run.json').write_text(json.dumps(run, indent=2) + '\n', encoding='utf-8')
print('Normalized rules:', json.dumps(rules))
print(json.dumps(run, indent=2))
PY
```

Record the normalized rules, `stream_id`, and author DID. The DID is a public
identifier, not a credential.

## 3. Start the live pipeline

In terminal A, start the coordinator. The app password is read with a hidden
prompt and passed only through the child process environment. The wrapper
ignores `Ctrl-C` itself and waits, so the coordinator can shut its workers down
gracefully:

```shell
date -u +"%Y-%m-%dT%H:%M:%SZ"
python - <<'PY'
import os
import signal
import subprocess
import sys
from getpass import getpass
from pathlib import Path

folder = Path(os.environ['US02_DIR'])
env = os.environ.copy()
env['SPOILER_LABELER_IDENTIFIER'] = input('Authorized moderator handle: ').strip()
env['SPOILER_LABELER_APP_PASSWORD'] = getpass('Bluesky app password: ')
process = subprocess.Popen(
    [sys.executable, 'coordinator.py', '--config', str(folder / 'config-live.json')], env=env,
)
signal.signal(signal.SIGINT, signal.SIG_IGN)
print('coordinator exit status:', process.wait())
PY
```

Wait for a reader line like
`{"stream": "us02-live-...", "connected": true, "cursor": null, "endpoint": "wss://..."}`.
Record its UTC time and endpoint. Do not create the test posts before this line
appears: with a fresh cursor the reader receives only events after it connects.

If the coordinator exits with a configuration error, a publisher halt (exit 78
or 79), or a `Label publishing is stopped` banner, stop and follow
[failure handling](../operations.md#failure-handling). Do not retry logins in a loop.

## 4. Create the controlled posts

From the **test author account**, create two new posts and record each
post's UTC time and `https://bsky.app/profile/.../post/...` link:

| Post | Example text | Expected |
| --- | --- | --- |
| Positive | `US-02 test <UTC time>: spoiler - the lighthouse keeper was the captain.` | One `spoiler` label |
| Negative control | `US-02 control <UTC time>: a quiet walk by the harbour.` | No label |

For the `spoiler`-only rules on this branch, the positive must contain
`spoiler` as a standalone word. Confirm the recorded rules before choosing
both posts: if rules change, verify the positive matches and the negative does
not. The examples below describe the `spoiler`-only rules.
 Avoid `spoilers`,
`spoilered`, and `spoiler_alert`; the current rule does not match them. The
negative control must not contain `spoiler` at all, including `spoiler-free`,
which does match. Do not edit either post: an edit creates a new CID, which the
reader ignores, and a label applies to the classified CID only.

## 5. Observe the pipeline

Open <http://127.0.0.1:8765/>. Within about a minute of the positive post,
expect the Performance tab's ingested and published counts to rise and the
**Stats for Nerds** tab to list the positive post's text with its publication
time. The negative post must not appear there. Take dated screenshots of both
tabs; do not capture terminal output containing anything secret.

Wait at least two minutes after the negative post, then stop terminal A with
`Ctrl-C` and wait for the coordinator to exit. Then record the queue counters
from the temporary databases (read-only; it prints counts only):

```shell
python - <<'PY'
import json
import os
from pathlib import Path

import coordinator
from Bluesky_interface.post_fetcher_interface import ShardedPostQueue
from spoiler_interface.spoiler_interface import ShardedLabelQueue

folder = Path(os.environ['US02_DIR'])
databases = coordinator.load_config(folder / 'config-live.json')['databases']
posts = ShardedPostQueue(coordinator.configured_post_shard_paths(databases['posts'], 1), migrate=False)
labels = ShardedLabelQueue(coordinator.configured_label_shard_paths(databases['labels'], 1), migrate=False)
try:
    post_metrics, label_metrics = posts.metrics(), labels.metrics()
finally:
    posts.close()
    labels.close()
print(json.dumps({
    'posts': {key: post_metrics[key] for key in ('ingested_total', 'acknowledged_total', 'available', 'leased', 'dead')},
    'labels': {key: label_metrics[key] for key in ('enqueued_total', 'published_total', 'available', 'leased', 'dead')},
}, indent=2))
PY
```

If the author made no other posts after the reader connected, expect
`ingested_total` and `acknowledged_total` of 2 (only the two controlled
posts), `enqueued_total` and `published_total` of 1, and no available, leased,
or dead jobs. A drained queue alone is not proof of publication; the
`published_total` and the label query below are.

## 6. Query the labeler

Run the read-only helper with the two post links. It resolves each post's
current URI and CID, asks the labeler's public `queryLabels` endpoint for its
labels, and saves dated JSON:

```shell
python tests/label_query.py \
  --service-url https://team5-spoiler-ozone.westus2.cloudapp.azure.com \
  --labeler-did did:plc:4yghks6ix2pdfkxwir4xl6ol \
  --positive "<positive bsky.app link>" \
  --negative "<negative bsky.app link>" > "$US02_DIR/label-query.json"
echo "exit status: $?"
cat "$US02_DIR/label-query.json"
```

Use the service URL and DID recorded in step 2 if they differ. Expect
`"status": "verified"`: the positive has `active_spoiler_on_exact_cid: true` and
the negative has no active labels. Compare the positive's URI and CID with the
post link. A `"result": "error"` means the lookup failed or the post is gone; it
is not a negative result. If the positive is not yet labeled, wait a few
minutes and repeat; record each attempt.

## 7. Check the subscriber view

Sign in as the **subscriber account**. Confirm it is subscribed to the labeler
and that **Spoiler** is set to **Warn**. Open the test author's profile feed,
then each post. Expect a Spoiler warning on the positive post and none on the
negative control. Allow time for propagation, refresh, and record the UTC time,
client (web, iOS, Android), and version of each observation. Take screenshots
that show the post and warning, cropped to exclude unrelated accounts.

## 8. Clean up

1. Confirm the coordinator and its children have stopped:
   `pgrep -fl "$US02_DIR" || echo "stopped"`.
2. Copy only the evidence you will keep: `run.json`, `rules.json`,
   `label-query.json`, the counter output, and screenshots. Do not copy the
   SQLite databases; they contain post text.
3. Delete the temporary folder: `rm -rf "$US02_DIR" && unset US02_DIR`.
4. Optional: correct the test label in Ozone with the
   [correction workflow](../ozone/ozone-operator-runbook.md#6-correct-a-label) once all
   evidence is recorded. Afterwards `label_query.py` reports the positive as
   `fail` (negated), which is expected. Deleting the test posts is also
   optional; afterwards the helper reports them as `error`.

## Setup and limitations

- **Temporary service.** Ozone runs on a temporary Azure VM with trial credit.
  Its URL, availability, and stored labels can change or disappear; this is a
  dated observation, not a service guarantee.
- **Subscription required.** Only users who subscribe to the labeler see its
  labels, according to their label preference. Bluesky applies labelers through
  the `atproto-accept-labelers` mechanism described in the
  [label specification](https://atproto.com/specs/label) and
  [subscriptions guide](https://atproto.com/guides/subscriptions). A
  non-subscriber is not expected to see a warning.
- **Propagation delay.** Jetstream delivery, queueing, Ozone, and the Bluesky
  AppView each add delay. A label may be visible to `queryLabels` before a
  client displays it, and a profile feed and a post view may update at
  different times.
- **Keyword detector.** The rule is a case-insensitive whole-word match on
  `spoiler`. False positives include `spoiler-free`, `no spoiler here`, and
  `rear spoiler on my car`. False negatives include `spoilers ahead`,
  `spoilered`, `spoiler_alert`, and any real spoiler that does not use the word.
- **Author allowlist.** It is applied by the reader after it receives the
  public post stream. Jetstream's legacy `/subscribe` endpoint is not
  documented to filter commit events by author, so no server-side filter is
  requested (see [labeling scope](../operations.md#labeling-scope)).
- **Jetstream window.** A fresh `stream_id` starts at the live end of the
  stream. Posts made before the reader connected are not processed.
- **Label scope.** A label applies to the classified CID. Edited posts are not
  reprocessed, and post updates and deletes are outside the pipeline.
- **Restart and duplicate delivery** are not exercised by this procedure.
  See the [Ozone publication evidence](../ozone/ozone-publication-evidence.md)
  for controlled service experiments and `tests/test_automatic_labeling.py`
  and `tests/test_pipeline.py` for automated checks with temporary databases.
  Record the commit and results of any tests used as evidence.
