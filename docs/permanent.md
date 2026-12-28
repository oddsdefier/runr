# Keep runners ready

The controller keeps one runner online for each role.
After a job, the controller clears that role's work files and starts a new container.
The server stays online.

| Role | Example repository | Last workflow label | What the job gets |
| --- | --- | --- | --- |
| General | `alex/widget` | `widget` | Minimal Linux runner (`zstd`, `jq`, `ripgrep`) |
| Database | `alex/widget` | `widget-db` | A separate rootless Docker engine |
| Browser, optional | `alex/site` | `site` | Browser libraries and fonts |

General and database runners share a repository. The browser runner uses a second repository under the same owner.
Only combine repositories whose maintainers trust each other.
Permanent runners derive labels from lowercase repository names. They ignore `pools.json`.

## Preview the roles

Run this command offline with Python 3.12 on Linux. Copy the printed `runs-on` line for each job.
Pass `--arch arm64` for an ARM64 server.

```sh
runr permanent --host build-01 --repo alex/widget --browser-repo alex/site --bootstrap root@203.0.113.8
```

## Repository access

Use a private repository without forks. Sign into GitHub CLI with administrator access.
By default, runr requires the personal owner as the only collaborator.

For a team, disable forking and add `--trusted-writer LOGIN` for each reviewed writer.
This option switches both repositories to the same list of trusted writers.
The list includes the owner. Review workflow triggers and dependencies before installation.

## Prepare the controller

Use Linux with Python 3.12, GitHub CLI, systemd user services and Tailscale.
Enable user lingering so the services can run after logout.
Make sure those services can find `gh` and `tailscale` and use your GitHub login.

Choose a unique Tailscale name. The examples use `build-01`.
Replace every example address and repository before you apply a setup.

## Install on a fresh server

Use x86-64 or arm64 Debian 12 or 13, or Ubuntu 22.04 or 24.04.
The server needs systemd, user namespaces, FUSE, TUN and 14 GiB free under `/var/lib`.
Start without Docker or Tailscale. Use SSH on port 22 with root or passwordless sudo.

Verify the provider SSH key and save it in your known hosts file.
Test console access before installation. Allow Tailscale SSH to the administrator and `ciworker` from the controller.
The installer blocks public SSH on port 22 after it checks private access.

Preview the files on the controller. Omit `--browser-repo` for two roles.

```sh
runr permanent --host build-01 --repo alex/widget --browser-repo alex/site \
  --bootstrap root@203.0.113.8 --output "$HOME/runr-preview"
```

Review the preview directory. Apply the same settings when ready.

```sh
runr permanent --host build-01 --repo alex/widget --browser-repo alex/site \
  --bootstrap root@203.0.113.8 --apply
```

Approve the Tailscale sign-in link privately.
For unattended enrollment, add `--auth-key-file` with the path to an owner-only, single-use key.

The installer enables unattended package updates and disables automatic reboots.
It installs Docker, Tailscale, bridge rules and a restricted command for `ciworker`.
It builds the images and starts the controller services.
The weekly image check selects a stable runner release at least seven days old, verifies the listener version, swaps the local tag, and prunes old images.

## Install on an existing Tailscale server

Use an empty, dedicated server with Docker Engine, Compose v2, BuildKit, nftables, curl, jq, diff and flock.
Keep the same hardware and systemd requirements.
The non-root account needs local Docker access and passwordless sudo.
This path leaves SSH access and package updates under your control.

```sh
runr permanent --host build-01 --repo alex/widget --user admin --ip 100.100.20.30
runr permanent --host build-01 --repo alex/widget --user admin --ip 100.100.20.30 --apply
```

## Verify the installation

On the controller, check the services and GitHub registrations.
Include `ci-build-01-worker@browser.service` if you chose the browser role.

```sh
systemctl --user is-active ci-build-01-worker@general.service ci-build-01-worker@db.service ci-build-01-health.timer
python3 -IB "$HOME/.local/share/runr/build-01/controller/runner-health.py"
```

Expect each role to report `idle` or `busy`.
On the worker, check the database engine and image timer.

```sh
sudo /usr/local/sbin/ci-control db verify
systemctl is-active ci-images.timer
sudo nft list table inet ci_guard
```

Look for `name=rootless`. Fresh installations also provide `sudo /usr/local/sbin/infra-verify`.
[Queue a test job](../README.md#queue-a-test-job) for each role.
Use each role's printed `runs-on` line in the matching repository.
Check the runner name for the prefix `ci-build-01-`.

## Recover after a failure

If private SSH fails during setup, check the provider console.
The installer schedules removal of the temporary SSH rule after three minutes.
It cancels that timer once it confirms private access and saves the rule.
Verify access before closing the console.

Inspect the controller log with `journalctl --user -u 'ci-build-01-worker@*'`.
Check `journalctl -u ci-images.service` on the worker for build errors.
A failed install can leave packages, files or services behind.

Repeat the same command to check a healthy installation.
To update an existing server (new `runr` release, updated `--trusted-writer` list, or adding `--browser-repo`), use `--upgrade`:

```sh
runr permanent --host build-01 --repo alex/widget --upgrade
runr permanent --host build-01 --repo alex/widget --upgrade --admin ubuntu --apply
```

To retire a server cleanly on the controller and delete offline registrations, use `--retire`:

```sh
runr permanent --host build-01 --repo alex/widget --retire
runr permanent --host build-01 --repo alex/widget --retire --apply
```

See [upgrading.md](upgrading.md) for full lifecycle details.
