# Architecture

`runr` separates the controller from every worker.
GitHub administrator credentials never leave the controller.
Workers receive only a single-use Just-In-Time (JIT) registration that expires after one job.

This page is the short overview. The [developer guide](developer-guide.md) has the detailed flows, diagrams and extension recipes.

## Layout

```text
src/runr/
  cli.py         Command router, doctor, uninstall
  config.py      pools.json, defaults, custom Dockerfile hashing, workflow templates
  github.py      FIFO queue lookup, trust checks, JIT minting, status, cleanup
  trust.py       Sole-owner and reviewed-writer repository checks
  ssh.py         SSH host setup, resource check, remote Docker execution
  invite.py      One-time Tailscale TLS invitation server
  colab.py       Google Colab CLI automation and manual handoff
  lock.py        Per-pool and per-host advisory file locks
  worker.py      Standalone stdlib-only worker (no runr.* imports)
  assets/        guard.nft, prepare-host.sh, general and browser Dockerfiles
  permanent/     Always-on VPS installer, upgrade, retire, supervisor, and worker assets
```

## Why `worker.py` stays standalone

`runr` ships `src/runr/worker.py` directly over SSH stdin and into Google Colab runtimes without installing a Python package on the remote machine.
Because `worker.py` imports only the Python standard library, it runs cleanly on any Linux x86-64 or arm64 host with Python 3.10.12 or later.
The manual notebook in `colab/Colab.ipynb` verifies the exact SHA-256 of `worker.py` before running it.

## Trust boundaries

1. **Controller**: holds `gh` login and pool configuration. Checks repository privacy, fork count, and collaborators before every registration. Refuses to run jobs on itself by hashing `/etc/machine-id`.
2. **Temporary SSH host**: prepared with Docker, BuildKit, and `ci_guard` (`nftables`). Runs each job in a disposable container with `--cap-drop=ALL`, `--security-opt=no-new-privileges`, `--init`, PID limits, and memory/swap caps. Receives the JIT config over stdin.
3. **Permanent VPS**: splits operator access from the unprivileged `ciworker` account. `ciworker` is not in the `docker` group and can run only `sudo -n /usr/local/sbin/ci-control`. The `db` role uses a separate rootless Docker engine (`docker:dind-rootless`) rather than the host socket. The controller pins the worker's Tailscale node ID before every remote command.
4. **Google Colab**: runs native mode on a fresh VM outside your tailnet. `job.json` is unlinked before `Runner.Listener` starts, and the runner drops to UID/GID `65534`. The VM stops in a `finally` block after the job ends.

## Pin governance

`pins.json` records every pinned external artifact in one place:

- `app_version`
- `actions_runner` version plus `x86_64` and `aarch64` SHA-256 digests
- Docker and Tailscale APT GPG key SHA-256 hashes
- Rootless DinD image digest (`docker@sha256:...`)
- `google-colab-cli` version

`scripts/sync-pins.py --check` and `tests/test_pins.py` fail CI if any file drifts from `pins.json` or if `colab/Colab.ipynb` has a stale `worker.py` checksum.
