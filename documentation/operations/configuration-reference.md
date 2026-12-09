# Configuration reference

This page lists every setting the pipeline reads, with its type, the default
used when the key is omitted, and what it changes. Defaults come from the
code, not from the shipped file; where `config/pipeline.json` sets a
different value, both are shown. For worked examples, see
[Operations](../operations.md).

There are two files:

- the **pipeline file**, `config/pipeline.json` by default, chosen with
  `python coordinator.py --config <path>`;
- the **tag file**, `config/spoiler_tags.json` by default, chosen by
  `detectors.tag_config`.

## How paths are resolved

The `--config` path is resolved from the directory you run the command in.
Paths *inside* the pipeline file (`databases.posts`, `databases.labels`,
`detectors.tag_config`, `metrics.tag_config`, `metrics.dashboard_directory`,
`reader.input`, and `supervision.status_file`) are resolved from the
repository root, wherever the pipeline file is. So is `--input`: a relative
replay path is read from the repository root, not from the current
directory. Absolute paths work everywhere.

## When settings take effect

The coordinator reads both files once at startup and validates them before
it touches any queue. A validation error prints `[coordinator] <message>` and
exits with status 2. Every change needs a coordinator restart. The metrics
gateway also re-reads the tag file for display, but that does not change
what the detectors use.

## Pipeline file

The top-level objects `databases`, `reader`, `detectors`, `publishers`, and
`metrics` are required; startup fails if one is missing. `supervision` is
optional.

### `databases`

| Key | Type | Default | Shipped | Effect |
| --- | --- | --- | --- | --- |
| `posts` | path | Required | `data/posts.sqlite3` | Base path of the post queue. Shard files, the manifest, and the lock file are created beside it; see [Sharding and storage](../architecture/storage.md#files-on-disk). Must be on local disk. |
| `labels` | path | Required | `data/labels.sqlite3` | Base path of the label queue, as above. |
| `post_shards` | positive integer | 1 | 8 | Number of post queue shards. May not exceed `detectors.workers` when that is above 0. Changing it reshards the backlog at the next start. |
| `label_shards` | positive integer | 1 | 8 | Number of label queue shards. May not exceed `publishers.workers` when that is above 0. Changing it reshards the backlog at the next start. |

### `reader`

| Key | Type | Default | Shipped | Effect |
| --- | --- | --- | --- | --- |
| `enabled` | boolean | `true` | `true` | `false` starts no reader. Detectors and publishers still run and work through whatever is already queued. |
| `endpoints` | array of URLs | None | Four public Jetstream `/subscribe` URLs | Jetstream servers to connect to, in rotation on errors and stalls. Must be non-empty if present. |
| `endpoint` | URL | None | Not set | Older single-endpoint form, used only when `endpoints` is absent. |
| `input` | path or `null` | `null` | `null` | A JSON Lines file to replay instead of the live stream. `--input` on the command line overrides it. |
| `max_events` | integer or `null` | `null` | `null` | Stop the live reader after this many Jetstream messages. `--max-events` overrides it. Ignored when replaying a file. |
| `stream_id` | string | `jetstream-jsonl` | `jetstream2-us-west-posts-v1` | Name under which the cursor is stored, and an input to every post job ID. A new value starts a new cursor, so the reader begins at the live tail instead of resuming. |
| `collection` | string | `app.bsky.feed.post` | `app.bsky.feed.post` | Collection requested from Jetstream. The reader only accepts posts, so any other value means nothing is accepted. |
| `author_dids` | array of DIDs | Not set (all authors) | Not set | Optional ingestion filter: only posts by these `did:plc` or `did:web` authors are queued. Must be non-empty if present. Filtering happens locally; see [Labeling scope](../operations.md#labeling-scope). |
| `open_timeout` | seconds | 10 | 10 | Time allowed to open a WebSocket connection. |
| `ping_interval` | seconds | 20 | 20 | Interval between WebSocket keepalive pings. |
| `ping_timeout` | seconds | 20 | 20 | Time to wait for a ping reply before treating the connection as lost. |
| `idle_timeout_seconds` | seconds | 30 | 30 | If an open connection delivers no events for this long, the reader reconnects to the next endpoint. |
| `max_message_bytes` | integer | 4194304 (4 MiB) | 4194304 | Largest WebSocket message accepted. |

### `detectors`

| Key | Type | Default | Shipped | Effect |
| --- | --- | --- | --- | --- |
| `workers` | non-negative integer | Required | 40 | Number of detector processes. Detector `i` reads post shard `i mod post_shards`. |
| `tag_config` | path | `config/spoiler_tags.json` | `config/spoiler_tags.json` | The tag file the detectors load. Validated at startup. |
| `batch_size` | integer | 10 | 10 | Post jobs claimed per database transaction. |
| `write_buffer_size` | integer | 100 | 100 | Results a worker may hold while they are written to the label queue in the background. A full buffer makes the worker wait. |
| `poll_seconds` | seconds | 0.5 | 0.1 | How long an idle detector waits before checking for work again. |

Detection retries are not configurable: a failed post is retried after 5
seconds and becomes dead on its fifth attempt.

### `publishers`

| Key | Type | Default | Shipped | Effect |
| --- | --- | --- | --- | --- |
| `workers` | non-negative integer | Required | 20 | Number of publisher processes. Publisher `i` reads label shard `i mod label_shards`. In a live mode it may not exceed `live.max_workers`. |
| `mode` | `dry-run`, `controlled`, or `unrestricted` | `dry-run` | Not set | `dry-run` prints labels without contacting any service. `controlled` publishes only for `author_dids`. `unrestricted` publishes for any author. See [Labeling scope](../operations.md#labeling-scope). |
| `author_dids` | array of DIDs | Not set | Not set | Approved authors. Required and non-empty in `controlled` mode; not allowed in other modes. |
| `batch_size` | integer | 10 | 10 | Label jobs claimed per transaction in dry-run mode. Live modes use `live.batch_size` instead. |
| `poll_seconds` | seconds | 0.5 | 0.5 | How long an idle publisher waits before checking for work again. |
| `lease_seconds` | seconds | 60 | Not set | Live modes only: how long a claimed label job stays reserved. Must be longer than `live.batch_size` times the worst-case publish time. |
| `max_attempts` | positive integer | 8 | Not set | Live modes only: attempts before a transiently failing label job becomes dead. |
| `retry_base_seconds` | seconds | 5 | Not set | Live modes only: first backoff delay after a transient failure. Must be positive. |
| `retry_max_seconds` | seconds | 300 | Not set | Live modes only: longest backoff delay, and the cap on a `Retry-After` wait. Must be at least `retry_base_seconds`. |
| `dry_run` | `true` | Not set | `true` | Older setting kept for compatibility. Only `true` is accepted, and only when `mode` is absent; it means dry run. To publish, remove it and set `mode`. |
| `allow_public_labeling` | Not accepted | | | Older setting. Startup fails if it is present; use `mode`. |

In dry-run mode the lease, attempt, and retry keys are not passed to the
publishers, which use their own defaults: a 60-second lease, 5 attempts, and
backoff from 5 to 300 seconds. The dry-run client never fails, so these
rarely matter.

### `publishers.live`

Required when `mode` is `controlled` or `unrestricted` and `workers` is above
0. Only non-secret values belong here; credentials come from the
environment (see [below](#environment-variables)).

| Key | Type | Default | Effect |
| --- | --- | --- | --- |
| `pds_url` | URL | Required | The moderator account's PDS. Must be an `https://` origin with no credentials, path, query, or fragment. Redirects are not followed. |
| `labeler_did` | DID | Required | The Ozone service's `did:plc` or `did:web`. Sent in the `atproto-proxy` header. |
| `service_id` | string | `atproto_labeler` | DID service fragment used in the proxy header, without `#`. |
| `request_timeout_seconds` | seconds | 10 | Timeout for each HTTP request. One publish can take up to four requests, so the worst case is four times this value. |
| `batch_size` | positive integer | 1 | Label jobs claimed per transaction in live mode. |
| `max_workers` | positive integer | 1 | Upper limit on `publishers.workers` in live mode, because each publisher signs in separately and sign-ins are rate limited. |
| `login_min_interval_seconds` | seconds | 60 | Minimum time between sign-ins by one publisher. A job that needs a new session sooner is retried after the interval. Must not be negative. |
| `mod_tool_name` | string | `bluesky-spoiler-detection` | Name sent in each label event's `modTool` field, together with the job ID and detector version as metadata. Must not be empty. |

With the defaults, the worst case is 1 x 4 x 10 = 40 seconds, inside the
60-second lease. Live mode also requires the tag file's `label_value` to
match `^[a-z-]+$` and be at most 128 bytes.

### `metrics`

| Key | Type | Default | Shipped | Effect |
| --- | --- | --- | --- | --- |
| `enabled` | boolean | `true` | `true` | `false` starts no gateway and no dashboard. |
| `host` | loopback address | `127.0.0.1` | `127.0.0.1` | Address the gateway listens on. Anything other than a loopback address or `localhost` is refused. |
| `port` | integer | 8765 | 8765 | Port for the dashboard, `/metrics`, and `/health`. |
| `tag_config` | path | `config/spoiler_tags.json` | `config/spoiler_tags.json` | Tag file shown on the dashboard. Keep it the same as `detectors.tag_config`. |
| `dashboard_directory` | path | `docs` | `docs` | Directory holding the dashboard page. |
| `window_seconds` | integer | 300 | 300 | Rolling window over the stored per-minute buckets, used for averages such as traversal and claim time. |
| `live_rate_window_seconds` | seconds | 10 | 10 | Window for the live rates on the dashboard. |
| `caught_up_lag_seconds` | seconds | 10 | 10 | Largest source lag still shown as *Up to date*. |
| `startup_timeout_seconds` | seconds | 60 | 60 | How long the coordinator waits for the gateway's `/health` before giving up. |
| `open_browser` | boolean | `true` | `true` | Open the dashboard in a browser once the gateway is ready. |

### `supervision`

| Key | Type | Default | Shipped | Effect |
| --- | --- | --- | --- | --- |
| `poll_seconds` | seconds | 0.5 | 0.5 | How often the coordinator checks its children. |
| `restart_delay_seconds` | seconds | 1.0 | 1.0 | Wait before restarting a detector or publisher that exited. |
| `max_restarts` | integer | 5 | 5 | Restarts allowed per worker before the coordinator stops the pipeline. |
| `shutdown_timeout_seconds` | seconds | 5.0 | 15.0 | Time children get to exit on shutdown before they are killed. |
| `status_file` | path | `data/supervisor-status.json` | Not set | Where the coordinator records publisher halts for the dashboard. |

## Tag file

| Key | Type | Default | Effect |
| --- | --- | --- | --- |
| `tags` | array | Required | Unscheduled keywords, always active. Values are converted to strings, trimmed, blanks dropped, and exact duplicates removed. May be empty. The shipped file has 94 tags. |
| `label_value` | string | `spoiler` | Label value on every positive label job. |
| `version` | string | `keyword-v1` | Detector version recorded on label jobs. The shipped file sets `keyword-v2`. The dashboard shows `unknown` when it is omitted. |
| `scheduled_rules` | array of rules | `[]` | Keywords active only during a time window. The shipped file has none. |

Each scheduled rule has exactly these keys:

| Key | Type | Effect |
| --- | --- | --- |
| `tags` | array of strings | Keywords for this window. Trimmed, blanks dropped, duplicates removed; at least one must remain. |
| `starts_at` | RFC 3339 timestamp | Start of the window, inclusive. Whole seconds, with `Z` or a `+HH:MM`/`-HH:MM` offset. |
| `ends_at` | RFC 3339 timestamp | End of the window, exclusive. Must be later than `starts_at`. |

The full rules, including which time a post is judged by, are in
[Detection rules](../architecture/detection.md#scheduled-rules).

## Environment variables

| Variable | Needed when | Value |
| --- | --- | --- |
| `SPOILER_LABELER_IDENTIFIER` | A live mode with publishers | Handle or DID of the moderator account. |
| `SPOILER_LABELER_APP_PASSWORD` | A live mode with publishers | App password of that account. |

If either is missing, startup fails and names only the missing variable. Never
put these values in a configuration file, on a command line, or in a log; see
[Secrets handling](../deployment/secrets.md).

## Command-line options

| Option | Effect |
| --- | --- |
| `--config <path>` | Pipeline file to use. Default `config/pipeline.json`. |
| `--input <path>` | Replay a JSON Lines file instead of the live stream. Overrides `reader.input`. A relative path is resolved from the repository root. |
| `--max-events <n>` | Stop the live reader after `n` messages. Overrides `reader.max_events`. |
