# Contributing to runr

Keep changes small, direct, and free of third-party Python dependencies.
Read the [developer guide](docs/developer-guide.md) for how the codebase fits together and the rules every change must keep.

## Local checks

All tests run offline without contacting GitHub, Docker Hub, SSH hosts, or Colab:

```sh
make test        # unit tests only
make check       # pin check, Ruff, ShellCheck, bash -n, Compose, and unit tests
make build       # build wheel and sdist
```

## Rules to keep

- Use only the Python 3.12 standard library in `src/runr/`.
- Keep `src/runr/worker.py` completely standalone (zero `runr.*` imports, Python 3.10.12+ compatible).
- Run `make sync-pins` after editing `src/runr/worker.py` or `pins.json` so `colab/Colab.ipynb` and target files stay in sync.
- Write a failing test before fixing a bug.
- Never commit personal hostnames, Tailscale IPs, private repo names, or tokens.
- Keep docs plain and accurate. See [SECURITY.md](SECURITY.md) for the trust model.
