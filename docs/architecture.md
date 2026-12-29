# Architecture

`runr` splits the controller from every worker. Your GitHub admin login stays on the controller; workers only ever get a single-use JIT registration that expires after one job.

This page is the short overview. Read the [developer guide](developer-guide.md) for sequence diagrams, internal details, and extension recipes.

## Layout

```text
src/runr/
  cli.py         Command router, doctor, uninstall
  config.py      pools.json, defaults, custom Dockerfile hashing, workflows
  github.py      FIFO queue lookup, trust checks, JIT creation, status, cleanup
  trust.py       Sole-owner and reviewed-writer checks (also copied to permanent bundles)
  ssh.py         SSH host setup, probe, remote Docker runs
  invite.py      One-time Tailscale TLS invitation server
  colab.py       Google Colab automation and manual handoff
  lock.py        Per-pool and per-host advisory file locks
  safety.py      Shared file I/O, atomic writes, locks, redaction, time, HTTPS
  worker.py      Standalone stdlib-only worker (no runr.* imports)
  assets/        guard.nft, prepare-host.sh, general and browser Dockerfiles
  fleet/         Multi-provider fleet orchestration, HA state, recovery, and CLI
  permanent/     Always-on VPS install, upgrade, retire, supervisor, and worker assets
```

## Trust boundaries

The controller holds `gh` credentials and checks repository privacy, fork count, and collaborators before every registration. It hashes `/etc/machine-id` so it cannot accidentally run jobs on itself through an SSH alias.

Temporary SSH hosts run jobs inside disposable containers with `--cap-drop=ALL`, `--security-opt=no-new-privileges`, `--init`, PID limits, and memory/swap caps. The `ci_guard` firewall (`guard.nft`) blocks container egress to the host, private networks, link-local metadata, and Tailscale.

Permanent VPS hosts separate admin access from the `ciworker` account. `ciworker` is not in the `docker` group and can run only `sudo -n /usr/local/sbin/ci-control`. The `db` role talks to its own rootless Docker engine rather than the host socket, and the controller pins the worker's Tailscale node ID before every command.

Google Colab runs jobs natively on a fresh VM outside your tailnet. `job.json` is unlinked before `Runner.Listener` starts, the process drops to UID/GID `65534` when started as root, and the controller stops the VM in a `finally` block.

## Why `worker.py` stays standalone

`runr` sends `src/runr/worker.py` directly over SSH stdin and into Colab VMs without installing a package on the remote host. Keeping it on the Python standard library (compatible back to 3.10.12) means any fresh Linux VM can run it as-is.

## Pin governance

`pins.json` tracks every external version and checksum in one place: `app_version`, `actions/runner` version and x64/arm64 digests, Docker and Tailscale GPG key hashes, the rootless DinD image digest, and the Colab CLI version. `scripts/sync-pins.py --check` and `tests/test_pins.py` fail CI if any file drifts or if `colab/Colab.ipynb` holds a stale `worker.py` hash.
