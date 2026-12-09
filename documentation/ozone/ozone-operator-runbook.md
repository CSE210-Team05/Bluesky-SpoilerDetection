# Ozone operator runbook

This guide covers the team's temporary Azure Ozone service and a controlled
publisher test. It was checked against the deployment on 2026-12-05; its
address and availability can change. The service and publisher are separate:
Ozone and the Python pipeline run as separate services on the temporary Azure
VM in the documented demo; the pipeline can also be run elsewhere. See
[operations](../operations.md) for configuration and retry details and
[publication evidence](ozone-publication-evidence.md) for the tests performed.
For automatic labeling from live Jetstream with controlled positive and
negative posts (issue #19), use the
[controlled live pipeline test](../deployment/deployment-live-test.md).

## Understand the roles and this test

Ozone is the service that issues and manages labels. The **labeler DID**
identifies the source of a label; an **authorized moderator account** is used
to submit a labeling action. The publisher authenticates with that moderator
account's PDS, which forwards the action to the labeler. The moderator's PDS
may differ from the labeler account's PDS.

These are separate from the **test author**, who owns the post, the
**subscriber**, who checks the warning, and the VM's **SSH account**, which
provides host access. One account can serve more than one role in a controlled
test, but access to one role does not automatically grant another.

The procedure below replays one existing controlled post from a local file.
It checks the publisher-to-Ozone path and subscriber display, but it does not
test live Jetstream ingestion. For the running VM's live-stream test and its
dated results, see [controlled live pipeline test](../deployment/deployment-live-test.md).
The dry run and the real publication use separate queues: otherwise a
simulated acknowledgement could make the live test appear complete without
issuing a label.

## Access and prerequisites

- The tested Ozone address is
  <https://team5-spoiler-ozone.westus2.cloudapp.azure.com>. The public
  labeler account is `210-spoilerlabel-1.bsky.social`, with DID
  `did:plc:4yghks6ix2pdfkxwir4xl6ol`. Check with the service owner if the URL
  changes or is unavailable.
- To use the Ozone UI, sign in with an account authorized by that instance.
  Ask the service owner to grant your own account the appropriate role. Do not
  post passwords or verification codes in chat, issues, logs, or the repository.
- To publish from the pipeline, use an account authorized to apply labels and
  an app password for that account. A separate moderator account is useful for
  individual access; the controlled test used the labeler account. An app
  password is separate from the Bluesky account password and Ozone admin
  password. Use a password manager or another approved private channel.
- To verify display, use a separate Bluesky account subscribed to the labeler,
  with the spoiler label set to **Warn**, and create a fresh test post from an
  account you control. No access to the Azure VM is needed for UI review or
  publishing.
- To administer the VM, obtain access from its owner separately. The tested VM
  uses SSH keys; an Ozone login alone does not grant VM access. The temporary
  shared-key arrangement and current network rule are described in the
  [VM connection guide](../deployment/deployment-vm-access.md).

## Existing Azure deployment

The demo uses an Ubuntu VM in Azure West US 2. Its public DNS name is
`team5-spoiler-ozone.westus2.cloudapp.azure.com`, and the labeler identity
advertises that HTTPS endpoint. The VM is a temporary demo service, so its
owner must monitor the Azure subscription and credit expiry.

[Azure deployment](../deployment/index.md) describes the containers, ports,
files, and network rules on the VM, and [secrets handling](../deployment/secrets.md)
lists where Ozone's credentials live. The Ozone signing key and existing
database are part of the service's identity and history: preserve them
securely, and do not replace them with newly generated values when recovering
this service.

An operator with authorized SSH access can inspect the existing deployment:

```sh
cd ~/ozone-spoiler-demo
sudo docker compose ps
systemctl is-active caddy
```

For an already configured VM, `sudo docker compose up -d` starts its services
without deliberately deleting the volume. A tested backup and full rebuild
procedure is still needed before relying on this deployment for recovery.

## 1. Check the service

Open the Ozone URL and sign in. Check the service's `spoiler` definition in
**Configure** and look at **Events** if troubleshooting. A sign-in page or
HTTP 200 alone confirms the web endpoint responds; it does not establish that
label publication or subscriber delivery works.

The service's public identity declares where the labeler and its PDS are
hosted. The values used in the controlled test were:

| Setting | Tested value |
| --- | --- |
| Labeler DID | `did:plc:4yghks6ix2pdfkxwir4xl6ol` |
| Labeler account PDS | `https://woodtuft.us-west.host.bsky.network` |
| Ozone HTTPS endpoint | `https://team5-spoiler-ozone.westus2.cloudapp.azure.com` |

These are public identifiers, not credentials. Confirm them with the owner or
the public DID document before use. The publisher signs in at the **moderator
account's own PDS**, which proxies requests to the labeler. If using a separate
moderator account, find that account's PDS instead of assuming it is the
labeler account's PDS. The VM and Azure credits are temporary.

## 2. Prepare a one-post replay

On a Mac or Linux machine, check out the version containing the integrated
Ozone client, install dependencies from the repository root with
`python -m pip install -r requirements.txt`, and use Python 3.11 or newer.

Create a **new post you control** whose text contains the standalone word
`spoiler`. Copy its `https://bsky.app/profile/.../post/...` link. A fresh post
makes the result easy to distinguish from previous labels.

The commands below use a private temporary folder. They create **separate**
dry-run and live databases and supervisor status files, so a dry-run
acknowledgement cannot consume the live test job. They do not change
`config/pipeline.json` or the existing `data/` directory. Run them from the
repository root:

```shell
umask 077
export OZONE_TEST_DIR="$(mktemp -d "${TMPDIR:-/tmp}/ozone-operator-test.XXXXXX")"
```

The following prepares a single JSON Lines event from the public post record
and two isolated configurations. It prompts for the authorized moderator's PDS
URL and the post link; it does not ask for credentials or publish anything. For
the labeler account used in the earlier test, its PDS is shown in the table
above. A different moderator may have a different PDS.

```shell
python - <<'PY'
import json
import os
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen

from spoiler_interface.spoiler_core.spoiler_detector import load_detector

folder = Path(os.environ['OZONE_TEST_DIR'])
pds = input('Moderator account PDS URL: ').strip().rstrip('/')
pds_parts = urlsplit(pds)
if pds_parts.scheme != 'https' or not pds_parts.hostname or pds_parts.username or pds_parts.password or pds_parts.path or pds_parts.query or pds_parts.fragment:
    raise SystemExit('Expected an HTTPS PDS origin without credentials or a path.')
url = urlsplit(input('Controlled Bluesky post link: ').strip())
parts = url.path.strip('/').split('/')
if url.scheme != 'https' or url.netloc != 'bsky.app' or len(parts) != 4 or parts[0] != 'profile' or parts[2] != 'post':
    raise SystemExit('Expected a bsky.app profile/post link.')
query = urlencode({'repo': parts[1], 'collection': 'app.bsky.feed.post', 'rkey': parts[3]})
with urlopen('https://public.api.bsky.app/xrpc/com.atproto.repo.getRecord?' + query, timeout=20) as response:
    post = json.load(response)
uri, cid, record = post['uri'], post['cid'], post['value']
if not load_detector('config/spoiler_tags.json').detect(record.get('text', '')).is_spoiler:
    raise SystemExit('Post text does not match the configured spoiler detector.')
did = uri.removeprefix('at://').split('/')[0]
event = {'kind': 'commit', 'seq': 1, 'did': did, 'commit': {
    'operation': 'create', 'collection': 'app.bsky.feed.post',
    'rkey': parts[3], 'cid': cid, 'record': record,
}}
(folder / 'event.jsonl').write_text(json.dumps(event) + '\n', encoding='utf-8')
(folder / 'post.json').write_text(json.dumps({'uri': uri, 'cid': cid}) + '\n', encoding='utf-8')
base = json.loads(Path('config/pipeline.json').read_text(encoding='utf-8'))
for mode in ('dry', 'live'):
    config = json.loads(json.dumps(base))
    config['databases'].update(posts=str(folder / f'posts-{mode}.sqlite3'),
                               labels=str(folder / f'labels-{mode}.sqlite3'),
                               post_shards=1, label_shards=1)
    config['detectors'].update(workers=1, write_buffer_size=1)
    config['publishers'].pop('dry_run', None)
    config['publishers'].update(workers=1, mode='dry-run' if mode == 'dry' else 'controlled')
    if mode == 'live':
        config['publishers']['author_dids'] = [did]
    config['publishers']['live'] = {
        'pds_url': pds,
        'labeler_did': 'did:plc:4yghks6ix2pdfkxwir4xl6ol',
    }
    config['metrics']['enabled'] = False
    config.setdefault('supervision', {})['status_file'] = str(folder / f'status-{mode}.json')
    (folder / f'config-{mode}.json').write_text(json.dumps(config, indent=2) + '\n', encoding='utf-8')
print('Prepared one event:', uri, cid)
print('Temporary folder:', folder)
PY
```

## 3. Run the dry test

```shell
python coordinator.py --config "$OZONE_TEST_DIR/config-dry.json" \
  --input "$OZONE_TEST_DIR/event.jsonl"
```

Expect the reader to accept one post, a `dry_run_published` message for that
post, and the coordinator to report that its queues drained. A dry-run
acknowledgement is a simulation; it is not a label on Bluesky. If it fails,
stop and investigate before running live.

## 4. Publish the controlled test label

Only proceed for the post you control. This step publishes a real label. The
script reads the app password with a hidden prompt and passes it through the
child process environment; it does not save it in the repository or put it on
the command line. Enter the authorized account's handle and its app password.

```shell
python - <<'PY'
import os
import subprocess
import sys
from getpass import getpass
from pathlib import Path

folder = Path(os.environ['OZONE_TEST_DIR'])
env = os.environ.copy()
env['SPOILER_LABELER_IDENTIFIER'] = input('Authorized moderator handle: ').strip()
env['SPOILER_LABELER_APP_PASSWORD'] = getpass('Bluesky app password: ')
subprocess.run([
    sys.executable, 'coordinator.py',
    '--config', str(folder / 'config-live.json'),
    '--input', str(folder / 'event.jsonl'),
], env=env, check=True)
PY
```

A drained queue alone does not prove a label was published: jobs may also be
dead-lettered. If the publisher halts, stop and inspect its redacted error;
see [failure handling](../operations.md#failure-handling). Do not send credentials
or raw configuration files when requesting help.

**Do not omit `--input` from this live test.** Without it, the reader connects
to the public Jetstream feed. The keyword detector is a prototype and matches
unrelated posts: the default rules include common words such as `dies` and
`killed`. `--max-events` does not restrict authors.
Use dry run for an unrestricted live feed. Controlled publishing limits labels to the configured publisher allowlist; see
[labeling scope](../operations.md#labeling-scope).

## 5. Verify the label

The next command queries the public Ozone label endpoint for the recorded test
post. It checks the source DID, URI, CID, value, and whether the label is
negated. A fresh successful label should have `neg` absent or `false`.

```shell
python - <<'PY'
import json
import os
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

post = json.loads((Path(os.environ['OZONE_TEST_DIR']) / 'post.json').read_text())
did = 'did:plc:4yghks6ix2pdfkxwir4xl6ol'
params = urlencode({'uriPatterns': post['uri'], 'sources': did})
url = 'https://team5-spoiler-ozone.westus2.cloudapp.azure.com/xrpc/com.atproto.label.queryLabels?' + params
with urlopen(url, timeout=20) as response:
    labels = json.load(response).get('labels', [])
matching = [label for label in labels if label.get('src') == did
            and label.get('uri') == post['uri'] and label.get('cid') == post['cid']
            and label.get('val') == 'spoiler']
print('Matching labels:', len(matching))
for label in matching:
    print('value:', label['val'], 'negated:', label.get('neg', False), 'created:', label.get('cts'))
PY
```

Then view the test post from the separate subscribed account. With its label
preference set to Warn, the profile feed should show a spoiler warning. Allow
for propagation; a direct post view may display labels differently. Record
what was checked, the date, and the outcome without recording credentials.

## 6. Correct a label

Use this when a post was labeled by mistake, for example a spoiler-free review
or a car's rear spoiler, or to retract a test label. The pipeline has no
correction command; an authorized moderator corrects the label in Ozone's web
interface. Correction is tracked further in
[issue #22](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/22).

1. Sign in to Ozone and find the affected post by its Bluesky URL or AT URI.
   Confirm the subject and its currently applied label.
2. Open **Take Action**, choose **Label**, and deselect the highlighted
   `spoiler` chip so it is no longer highlighted. Add a reason if useful.
3. Submit, and confirm the moderation history reports `spoiler` as removed. The
   action affects only the selected subject.
4. Repeat the public query in step 5. The tested service returned the label
   with `negated: True`: Ozone keeps a record with `neg: true` that retracts
   the label, so a returned label record is not necessarily active.
5. Check the post from the subscribed account with a **Warn** preference.
   Refresh and allow time for the correction to propagate.

Correcting a label does not erase the pipeline's published-label history. That
history is why the pipeline does not send the same label again if it detects
the same post version later. The tested workflow and its limits are documented
in [publication evidence](ozone-publication-evidence.md#operator-correction-on-2026-12-05).

## 7. Troubleshooting and cleanup

- **Ozone unreachable:** ask the VM owner to check the Azure VM, Docker Compose
  services, Caddy, DNS, and ports. The tested deployment restored PostgreSQL,
  Ozone, and Caddy after a VM restart. VM maintenance and credential/key backups
  require separate administrator access.
- **Publisher halt or authentication error:** confirm the account, app
  password, Ozone authorization, PDS URL, and labeler DID. Follow the
  [publisher recovery steps](../operations.md#failure-handling); do not paste
  credentials into reports. A PDS `401` or `403` needs investigation, not
  repeated login attempts.
- **Queue drained but no label:** inspect publisher failures and dead letters;
  validate the public query and the exact URI/CID. A successful dry run never
  creates a live label.
- **Label present but no subscriber warning:** verify subscription and label
  preference, then refresh and allow for propagation. Check a feed and the
  direct post separately.
- **Finished:** keep any evidence needed for the project. The private temporary
  folder can be removed when no longer needed; it contains the test post text
  and queue data, not the app password. Do not remove shared runtime databases.
  Azure VM, disks, and public IP may continue to consume credit or incur
  charges; the owner should plan cleanup before the trial expires.
