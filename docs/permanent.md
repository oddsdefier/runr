# Keep runners ready

In permanent mode, the controller keeps one online runner per role on a dedicated VPS. After each job, the controller wipes that role's work directory and starts a fresh container.

| Role | Example repo | Last label | What the job gets |
| --- | --- | --- | --- |
| General | `alex/widget` | `widget` | Minimal runner (`zstd`, `jq`, `ripgrep`) |
| Database | `alex/widget` | `widget-db` | Separate rootless Docker engine |
| Browser (optional) | `alex/site` | `site` | Playwright browser libraries and fonts |

General and database share `--repo`; browser uses `--browser-repo` under the same owner. Combine repos only when their maintainers trust each other. Permanent mode derives labels from lowercase repo names and ignores `pools.json`.

## Preview the roles

Preview offline with Python 3.12+ (add `--arch arm64` for ARM64 servers):

```sh
runr permanent --host build-01 --repo alex/widget --browser-repo alex/site --bootstrap root@203.0.113.8
```

## Repository access

Use private repos without forks and a `gh` login with admin rights. By default, `runr` requires the personal owner as sole collaborator.
For teams, disable forking on the repos and pass `--trusted-writer LOGIN` for each reviewed writer (this applies to all roles).

## Prepare the controller

Use Linux with Python 3.12+, `gh`, `tailscale`, and systemd user services with lingering enabled (`loginctl enable-linger "$USER"`). Pick a unique Tailscale hostname for the worker (`build-01` below).

## Install on a fresh server

Start with a clean Debian 12/13 or Ubuntu 22.04/24.04 VPS (x86-64 or arm64) without Docker or Tailscale. It needs systemd, user namespaces, FUSE, TUN, 14 GiB free under `/var/lib`, and SSH on port 22 with root or passwordless sudo.

Save the provider SSH host key in `~/.ssh/known_hosts`, test your provider's rescue console, and allow Tailscale SSH from the controller to both your admin user and `ciworker`. After confirming Tailscale SSH works, the installer blocks public SSH on port 22.

Render an offline preview first (omit `--browser-repo` for two roles), inspect it, then apply:

```sh
runr permanent --host build-01 --repo alex/widget --browser-repo alex/site \
  --bootstrap root@203.0.113.8 --output "$HOME/runr-preview"

runr permanent --host build-01 --repo alex/widget --browser-repo alex/site \
  --bootstrap root@203.0.113.8 --apply
```

Approve the Tailscale sign-in link privately, or pass `--auth-key-file` with an owner-only single-use key.

The installer enables unattended security updates without auto-reboot, installs Docker, Tailscale, `ci_guard`, and restricted `ci-control` sudo for `ciworker`, builds the images, and starts the controller services. A weekly worker timer rebuilds images from stable `actions/runner` releases at least 7 days old and prunes old layers.

## Install on an existing Tailscale server

Bring an empty VPS that already has Docker Engine, Compose v2, BuildKit, `nftables`, `curl`, `jq`, `diff`, and `flock`, plus a non-root account with Docker access and passwordless sudo. SSH access and OS updates stay under your control.

```sh
runr permanent --host build-01 --repo alex/widget --user admin --ip 100.100.20.30
runr permanent --host build-01 --repo alex/widget --user admin --ip 100.100.20.30 --apply
```

## Verify the installation

On the controller (include `ci-build-01-worker@browser.service` if enabled):

```sh
systemctl --user is-active ci-build-01-worker@general.service ci-build-01-worker@db.service ci-build-01-health.timer
python3 -IB "$HOME/.local/share/runr/build-01/controller/runner-health.py"
```

Every role should report `idle` or `busy`. On the worker, verify rootless DinD, the image timer, and the firewall:

```sh
sudo /usr/local/sbin/ci-control db verify    # look for name=rootless
systemctl is-active ci-images.timer
sudo nft list table inet ci_guard
```

Fresh installs also include `sudo /usr/local/sbin/infra-verify`. [Queue a test job](../README.md#queue-a-test-job) for each role using its printed `runs-on` line.

## Upgrade, retire, or recover

If Tailscale SSH fails during lockdown, wait 3 minutes for the automatic rollback timer or use your provider console.
Check controller logs with `journalctl --user -u 'ci-build-01-worker@*'` and worker image logs with `journalctl -u ci-images.service`.

Update an existing server in place without stopping running jobs:

```sh
runr permanent --host build-01 --repo alex/widget --upgrade
runr permanent --host build-01 --repo alex/widget --upgrade --admin ubuntu --apply
```

Retire controller units and delete offline registrations:

```sh
runr permanent --host build-01 --repo alex/widget --retire
runr permanent --host build-01 --repo alex/widget --retire --apply
```

See [upgrading.md](upgrading.md) for full lifecycle details.
