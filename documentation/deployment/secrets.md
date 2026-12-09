# Secrets handling

This page lists every secret the system uses, where each one lives, and who
needs it. It never contains a secret's value, and neither should any other
file in this repository, an issue, a pull request, a chat message, or a log.

## Why the rules are strict

Most of these secrets act on public accounts. The labeler credentials can
publish labels that every subscriber sees, and the Ozone signing material
defines the labeler's identity. The shared SSH key gives everyone who holds it
the same `sudo` access, so a leak cannot be contained to one person. Treat a
leaked secret as compromised: revoke or replace it rather than hoping it was
not seen.

## Inventory

| Secret | Where it lives | Used by | Notes |
| --- | --- | --- | --- |
| Labeler moderator identifier and app password | `/etc/spoiler-pipeline/credentials.env` on the VM, owned by root with mode `600` | The pipeline's publisher workers, in live mode only | The only variables in the file are `SPOILER_LABELER_IDENTIFIER` and `SPOILER_LABELER_APP_PASSWORD`. Not needed for dry runs. |
| Ozone service credentials | `~/ozone-spoiler-demo/ozone.env` on the VM | Ozone container | Keep outside Git. |
| PostgreSQL credentials | `~/ozone-spoiler-demo/postgres.env` on the VM | PostgreSQL and Ozone containers | Keep outside Git. |
| Ozone signing key | Not recorded in these docs | Ozone | Part of the labeler's identity: never replace it with a newly generated key when recovering the service. Confirm its location with the service owner. |
| Ozone admin password | Not recorded in these docs | Ozone web interface | Separate from Bluesky account and app passwords. |
| Shared SSH private key | Each teammate's own computer, obtained privately from the VM owner | Teammates connecting as `azureuser` | See [VM access](deployment-vm-access.md). |
| Test author app passwords | Typed into a hidden prompt; never stored | `spoiler-live-test` | Never reuse the labeler credentials as author credentials. |

Public identifiers are not secrets: handles, DIDs, post URIs and CIDs, the Ozone
URL, and the labeler's PDS URL appear throughout these docs on purpose.

## How the labeler credentials reach the publisher

The systemd unit loads the credentials file with
`EnvironmentFile=-/etc/spoiler-pipeline/credentials.env`
([`deploy/spoiler-pipeline.service`](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/blob/main/deploy/spoiler-pipeline.service)).
The leading `-` tells systemd the file is optional, which is why dry runs work
without it. systemd passes the variables into the coordinator's environment,
and each publisher process inherits them.

The design keeps the values off disk in the repository and off command lines:

- `config/pipeline.json` and `/etc/spoiler-pipeline/pipeline.json` hold only
  non-secret settings such as the PDS URL and labeler DID.
- The coordinator passes publishers their non-secret settings as command-line
  arguments, but never the credentials, because other local users can read a
  process's command line.
- If the variables are missing in live mode, the coordinator refuses to start
  and prints only their names.
- The Ozone client replaces the app password and session tokens with
  `[redacted]` in error text before it is printed or stored in a job's
  `last_error`.

## Rules for people

- Create or edit secret files on the VM with `sudoedit` or another secure
  editor. Never `echo` a secret, paste it on a command line, or leave it in
  shell history.
- Use an app password, never an account password, for any automated sign-in.
  An app password can be revoked without changing the account password.
- Share secrets only through a private, trusted channel agreed with the VM or
  service owner, such as a password manager.
- Do not copy the VM's credential files for testing. Do not read the pipeline
  service's credentials when running the live test.
- Before sharing logs, reports, or screenshots, check them for secrets. Live
  test reports contain public identifiers only, but are still created with
  mode `600`.
- Files ending in `.env` are ignored by Git in this repository (see
  `.gitignore`). That is a safety net, not permission to keep secrets in the
  working tree.

## If a secret leaks

| Secret | Action |
| --- | --- |
| Labeler or test author app password | Revoke the app password in the account's Bluesky settings, create a new one, and update `credentials.env` (then restart the pipeline). |
| Shared SSH key | Tell the VM owner. The key must be replaced for everyone, because it cannot be revoked for one person. |
| Ozone, PostgreSQL, or signing credentials | Tell the service owner immediately. Recovery steps for these are not documented or tested. |
