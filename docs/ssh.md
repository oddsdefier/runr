# Run one Docker job over SSH

Use a dedicated Linux machine with its own Docker engine.
You supply the machine and pay for its uptime. Stopping the runner leaves the machine running.

## Before you start

Choose Debian 12 or 13, or Ubuntu 22.04 or 24.04, on x86-64 or arm64.
Use a fresh machine without containers. The installer needs root or passwordless sudo.
Verify the SSH host key with your provider.
Use `user@host` (IPv4, IPv6 or hostname) or save the host as `build-host` in your SSH configuration.
Check the address and key again after you replace or resume a machine.

[Set up the controller](../README.md#set-up-the-controller) first.

The installer adds missing Python, Docker, BuildKit and nftables packages.
It writes `/etc/docker/daemon.json` with local log rotation and public DNS (`1.1.1.1`, `8.8.8.8`) when missing, so private cloud resolvers do not break behind `ci_guard`.
It can restart Docker. It adds a non-root login to the Docker group.
Treat that account as a host administrator.

The [firewall rules](../src/runr/assets/guard.nft) affect every standard Docker bridge on the machine.
The installer loads them now and installs a startup service ordered after `nftables.service` on systemd hosts.
Check them again after reboot. Keep your provider firewall in place.

## Set up and run one job

[Queue a job](../README.md#queue-a-test-job), then run this command on the controller.

```sh
runr remote alex/widget build-host --setup
```

For a private team or organization repository with forking disabled, add `--trusted-writer LOGIN` for each reviewed writer.

An empty queue leaves the host untouched.
With a matching job, runr installs the packages and firewall rules, checks resources and builds the Docker image.
It checks the queue again before registration. If another worker claimed the job, the host stays ready.
Omit `--setup` for later jobs.

## Prepare the host before you queue a job

Run this command once to install the packages and rules without registering a runner.

```sh
runr setup build-host --apply
```

Add `--pool alex/widget` to check resources and build the image ahead of time.
Repeat the flag for another pool. Omit `--apply` for an offline preview.

## Use a prepared host

Skip setup when the host already has Python 3.10.12 or later, BuildKit and local Docker access.
Apply equivalent network rules first. The job command does not install or verify firewall rules.
Use a dedicated host even when your provider calls it a sandbox.

[Queue the test job](../README.md#queue-a-test-job), then run the command on the controller.

```sh
runr remote alex/widget build-host
```

An empty queue skips SSH. Otherwise runr checks the host and prepares the image before requesting registration.
Keep the terminal open. The controller allows 30 minutes for preparation and one hour for the runner.

Docker removes the container when it exits. Images stay on disk.
If SSH fails after registration, runr attempts to delete the unused runner automatically.
After a disconnect, check `docker ps -a` on the worker and the repository's runner list.
Check the job result before you stop or discard the machine.
