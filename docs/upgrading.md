# Upgrading and maintenance

## Upgrade the controller CLI

If you installed with `install.sh`, run the installer again. It verifies the new release against `checksums.txt`, switches `~/.local/lib/runr/current` atomically, and removes old versions while keeping `~/.config/runr/pools.json` and `~/.local/share/runr/`.

```sh
curl -fsSL https://raw.githubusercontent.com/oddsdefier/runr/main/install.sh | bash
```

Pin a specific release with `RUNR_VERSION=v0.1.0`.

If you installed with `uv` or `pipx`:

```sh
uv tool upgrade runr
```

## Upgrade a permanent VPS

In-place upgrades update the controller scripts, systemd units, `/opt/ci-worker`, `ci-control`, firewall rules, and `/etc/infra-manifest` without stopping active job containers or deleting `/var/lib/ci-worker`.

Preview changes offline first:

```sh
runr permanent --host build-01 --repo alex/widget --upgrade
```

Apply the upgrade. On a bootstrapped host where `ciworker` has restricted sudo, pass `--admin` with your Tailscale SSH administrator account (for example `root` or `ubuntu`):

```sh
runr permanent --host build-01 --repo alex/widget --upgrade --admin ubuntu --apply
```

Add `--browser-repo` or `--trusted-writer` flags to change roles or writer lists during the upgrade.

## Retire a permanent VPS

Preview retirement offline:

```sh
runr permanent --host build-01 --repo alex/widget --retire
```

Apply controller teardown (stops and disables user units, deletes offline `ci-build-01-*` registrations on GitHub, and removes `~/.local/share/runr/build-01`):

```sh
runr permanent --host build-01 --repo alex/widget --retire --apply
```

Once any in-flight job finishes, clean `/opt/ci-worker` and `/var/lib/ci-worker` on the worker host.

## Clean up orphaned runners

Inspect active runners and queued jobs:

```sh
runr status alex/widget
```

Preview and delete offline `runr-*` or `ci-*` registrations:

```sh
runr cleanup alex/widget
runr cleanup alex/widget --apply
```

## Rotate pinned versions and hashes (maintainers)

1. Check upstream pins:
   ```sh
   python3 -B scripts/sync-pins.py --check --upstream
   ```
2. Edit `pins.json` with the new version or digest.
3. Propagate into every file and refresh `colab/Colab.ipynb`:
   ```sh
   python3 -B scripts/sync-pins.py --apply
   ```
4. Run `make check` and `make build`.
5. Update `CHANGELOG.md`, commit, and push tag `vX.Y.Z` to trigger `.github/workflows/release.yml`.
