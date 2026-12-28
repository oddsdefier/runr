# Run one Docker job over SSH

Bring a dedicated Linux VM with its own Docker engine. You control its lifecycle; stopping a job leaves the VM running.

## Before you start

Use Debian 12/13 or Ubuntu 22.04/24.04 on x86-64 or arm64, with no existing containers and root or passwordless sudo.
Verify the SSH host key with your provider and save it in `~/.ssh/known_hosts`. You can pass `user@host` (IPv4, IPv6, or hostname) or an SSH alias like `build-host`.

[Set up the controller](../README.md#set-up-the-controller) first.

Host setup installs missing Python, Docker, BuildKit, and `nftables` packages. When `/etc/docker/daemon.json` does not exist, it creates one with local log rotation and public DNS (`1.1.1.1`, `8.8.8.8`) so private cloud resolvers do not break behind `ci_guard`. Setup can restart Docker and adds a non-root SSH login to the `docker` group, which grants host root access.

The [firewall rules](../src/runr/assets/guard.nft) apply to `docker0` and `br-*` bridges and run on boot via `ci-guard.service` (ordered after `nftables.service`). Verify them after a reboot and keep your provider firewall enabled.

## Set up and run one job

[Queue a job](../README.md#queue-a-test-job), then run:

```sh
runr remote alex/widget build-host --setup
```

For a private team or organization repo with forking disabled, add `--trusted-writer LOGIN` for each reviewed writer.

If no matching job is queued, the host stays untouched. Otherwise `runr` preps the host, checks resources, builds the image, re-checks the queue, registers a runner, and runs the job. Drop `--setup` on later jobs.

## Prepare the host before you queue a job

Install packages and firewall rules ahead of time without registering a runner:

```sh
runr setup build-host --apply
```

Add `--pool alex/widget` (repeatable) to check resources and pre-build images. Omit `--apply` for an offline preview.

## Use a prepared host

Skip setup if the VM already has Python 3.10.12+, BuildKit, Docker access, and equivalent bridge firewall rules.

```sh
runr remote alex/widget build-host
```

Keep the terminal open; `runr` allows 30 minutes for image build and 1 hour for the job. Docker removes the container on exit while keeping built images cached on disk. If SSH fails after registration, `runr` tries to delete the unused runner automatically; after a sudden disconnect, check `docker ps -a` on the host and `runr status` on the controller.
