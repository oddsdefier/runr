# Upgrading and maintenance

## Upgrade the controller CLI

If you installed with `install.sh`, run it again. It checks `checksums.txt`, swaps `~/.local/lib/runr/current` atomically, prunes old versions, and keeps `~/.config/runr/pools.json` and `~/.local/share/runr/`.

```sh
curl -fsSL https://raw.githubusercontent.com/oddsdefier/runr/main/install.sh | bash
```

Set `RUNR_VERSION=v0.1.0` to pin a release. If you installed with `uv`, run `uv tool upgrade runr`.

## Upgrade a permanent VPS

In-place upgrades update controller scripts, systemd units, `/opt/ci-worker`, `ci-control`, firewall rules, and `/etc/infra-manifest` without killing running job containers or wiping `/var/lib/ci-worker`.

Preview offline first, then apply. On a bootstrapped host where `ciworker` has restricted sudo, pass `--admin` with your Tailscale SSH admin user (such as `root` or `ubuntu`):

```sh
runr permanent --host build-01 --repo alex/widget --upgrade
runr permanent --host build-01 --repo alex/widget --upgrade --admin ubuntu --apply
```

Repeat any `--arch`, `--browser-repo`, or `--trusted-writer` flags you want to keep. Omitting `--browser-repo` removes the browser role.

## Retire a permanent VPS

Preview the teardown plan, then retire controller units and offline GitHub registrations:

```sh
runr permanent --host build-01 --repo alex/widget --retire
runr permanent --host build-01 --repo alex/widget --retire --apply
```

Wait for any busy job to finish, then delete `/opt/ci-worker`, `/var/lib/ci-worker`, and `/usr/local/sbin/ci-control` on the worker host.

## Clean up orphaned runners

```sh
runr status alex/widget
runr cleanup alex/widget          # preview offline runr-/ci- registrations
runr cleanup alex/widget --apply  # delete them
```

## Rotate pinned versions (maintainers)

1. Check upstream keys and runner releases: `python3 -B scripts/sync-pins.py --check --upstream`.
2. Update `pins.json` (verify any GPG key rotation against a second official source first).
3. Propagate pins and refresh `colab/Colab.ipynb`: `make sync-pins`.
4. Run `make check` and `make build`.
5. Update `CHANGELOG.md`, merge, and push tag `vX.Y.Z` to trigger `.github/workflows/release.yml`.
