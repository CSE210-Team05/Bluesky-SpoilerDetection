# Connect to the team Azure VM

This guide is for teammates using the temporary Ozone and spoiler-pipeline VM.
It covers connecting and inspecting the service. It does not deploy changes,
create posts, or restart the pipeline.

## What you need

- A terminal with an SSH client (the commands below are for macOS and Linux).
- The team's temporary SSH private key, obtained from the VM owner through a
  private, trusted channel. Store it on your computer; **never commit it, post
  it publicly, or put it in an issue, PR, or chat with unintended recipients**.
- The expected SSH host-key fingerprint from the VM owner, verified through a
  trusted channel. It identifies the server and is different from your private
  key. If you use Windows, use an SSH-capable terminal and follow its key-file
  permission guidance; the commands below assume macOS or Linux.

The team currently uses one shared private key and the `azureuser` Linux account
for this temporary VM. Everyone with the key and network access acts as the
same user, with the same permissions, including access to `sudo`. Individual
activity is difficult to
attribute, and a leaked key cannot be revoked for one person without replacing
it for everyone. Obtain permission from the VM owner before sharing it further.
The VM also has protected pipeline-service credentials; they are separate from
the SSH key and should not be read, copied, or reused for testing.

## Connect from your computer

1. Put the key in a private location on your computer. The example below uses
   `~/Downloads/spoiler-ozone-key.pem`; replace the path if you saved it
   elsewhere. Restrict its permissions:

   ```shell
   chmod 600 ~/Downloads/spoiler-ozone-key.pem
   ```

2. Connect:

   ```shell
   ssh -i ~/Downloads/spoiler-ozone-key.pem \
     azureuser@team5-spoiler-ozone.westus2.cloudapp.azure.com
   ```

3. On a first connection, SSH may show the server's host-key fingerprint. Compare
   it with the fingerprint supplied independently by the VM owner before typing
   `yes`. If it differs or SSH reports that the host key changed, stop and ask
   the owner; don't remove the warning or accept a new key without verification.
   A successful connection opens a shell such as `azureuser@spoiler-ozone-vm`.
   The VM owner can check its ED25519 fingerprint from an existing trusted VM
   session with `ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub`; compare
   the same key algorithm as the one SSH displays.

The team added a temporary Azure inbound rule allowing TCP port 22 from any IP
on 2026-12-08. This lets teammates connect from different networks while the rule
is active, but also permits anyone on the internet to attempt SSH. SSH
authentication still applies. The owner should remove the temporary rule when
it is no longer needed; individual IP-restricted rules can remain. VM availability,
DNS, and network rules may change, especially when the temporary deployment is
stopped or its Azure credits expire.

## Check the service

After connecting, these commands are read-only:

```shell
hostname
systemctl is-active spoiler-pipeline.service
systemctl status spoiler-pipeline.service --no-pager
```

`active` means systemd considers the pipeline service running; it does not by
itself establish that the stream is current or that labels are being published.
For the live dashboard and its SSH tunnel, see
[Open the dashboard](#open-the-dashboard).
Coordinate with the team before stopping, restarting, reconfiguring, or deploying
the service. Keep its queues, manifests, lock files, and private credentials.
To disconnect from the VM, type `exit`.

## Open the dashboard

The dashboard listens on the VM's loopback interface, so it is reachable from
the VM itself but is not a public website. An SSH tunnel lets your browser
reach that local service through your encrypted SSH connection.

On **your computer**, open a second terminal and run:

```shell
ssh -i ~/Downloads/spoiler-ozone-key.pem -N \
  -L 8765:127.0.0.1:8765 \
  azureuser@team5-spoiler-ozone.westus2.cloudapp.azure.com
```

Use your actual key path and confirm the host with the VM owner. The `-L`
option forwards your computer's port 8765 to port 8765 on the VM; `-N`
keeps the tunnel open without starting a remote shell. Leave that terminal
running and open <http://127.0.0.1:8765/> **on your computer**. Press
`Ctrl-C` in the tunnel terminal when finished. If your local port is already
in use, use `-L 8766:127.0.0.1:8765` and open port 8766 instead.

The dashboard can show recent acknowledged post text. Keep the metrics service
on loopback; do not expose it through Azure or a public reverse proxy.

## Understand the health signals

- **Service active:** systemd sees the coordinator process running. Check the
  dashboard as well: an active service alone does not establish stream
  freshness or successful publication.
- **Source freshness:** lag is measured from Jetstream event timestamps. A
  caught-up stream is evidence of recent source delivery, not evidence that
  every downstream job completed.
- **Queue depth and oldest age:** these show downstream backlog and how long
  work has been waiting. Empty queues do not prove the reader is caught up.
- **Detector throughput and positive-label rate:** throughput counts all
  classifications; the positive rate counts matches. A low positive rate
  alone does not mean the detector is slow.
- **Publication:** check publisher health and acknowledgements. In dry-run
  mode, an acknowledgement is a simulation, not a live label. A halted
  publisher can leave the reader and detector running while label jobs build up.

These signals are operational snapshots, not an accuracy test. For metric
definitions and failure handling, see [pipeline operations](../operations.md).
For the recorded controlled live test, see
[Azure pipeline evidence](deployment-live-test.md#observed-automated-run-2026-12-08).

## Troubleshooting

- **Connection times out:** Check with the VM owner that it is running, that the
  DNS name points to its current public IP, and that Azure's effective inbound
  rules allow TCP 22. Your network or VPN can also block outbound SSH. Do not
  assume a timeout means the key is incorrect.
- **Permission denied (publickey):** Confirm the username is `azureuser`, the
  `-i` path points to the team key, and you received the intended key. Ask the
  owner to check the VM's authorized keys if needed. Don't send the private key
  in a bug report.
- **Unprotected private key file:** On macOS or Linux, run the `chmod 600`
  command above on the actual key path and retry.
- **Host identification changed:** Stop and independently verify the expected
  fingerprint with the VM owner before taking any further action.

The VM owner can consult Microsoft's [SSH troubleshooting guide](https://learn.microsoft.com/en-us/troubleshoot/azure/virtual-machines/detailed-troubleshoot-ssh-connection)
for Azure networking and VM-side checks. For releases, see
[Releases and rollback](deployment-pipeline.md); for the controlled live test,
see the [live test guide](deployment-live-test.md).
