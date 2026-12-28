# Changelog

All notable changes to `runr` are recorded here.

## [Unreleased]

## [0.1.0] - 2026-12-28

### Added
- Installable zero-dependency Python 3.12 package (`src/runr/`) supporting `uv tool install`, `pipx`, direct checkouts, and `curl | bash` via `install.sh`.
- Single-job GitHub Actions runners over SSH (`runr setup`, `runr remote`), Tailscale invite (`runr offer`, `runr join`), permanent Linux VPS (`runr permanent`), and Google Colab (`runr-colab`).
- Day-2 lifecycle commands: `runr status`, `runr cleanup`, `runr doctor`, `runr uninstall`, `runr --version`, plus `runr permanent --upgrade` and `runr permanent --retire`.
- Custom per-pool Dockerfiles (`"dockerfile"` in `pools.json`) with content-hashed image tags, plus portable `browser.Dockerfile` apt resolution.
- ARM64 (`aarch64`) support alongside x86-64, IPv6 SSH targets, `--trusted-writer` support for organization repositories, and `--gpu` model selection for Colab.
- Pure Python 3.12 permanent supervisor and health check (no Node.js dependency).
- Single-source pin manifest (`pins.json`) with `scripts/sync-pins.py`, `Makefile`, offline tests, wheel smoke tests, build provenance release workflow, and weekly upstream pin checks.
