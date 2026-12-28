# Contributing to runr

Pull requests and bug reports are welcome. Keep changes small, direct, and free of third-party Python dependencies.

The [developer guide](docs/developer-guide.md) explains the code, the rules every change must keep, and how to extend, test and release it.

## Run checks locally

All tests run offline without contacting GitHub, Docker Hub, SSH hosts, or Colab.

```sh
make test
```

Run the full lint, pin consistency, and test gate:

```sh
make check
```

Build and verify the Python wheel:

```sh
make build
```

## Rules for changes

- Keep `src/runr/` on the Python 3.12 standard library with zero runtime dependencies.
- Keep `src/runr/worker.py` completely standalone (no `runr.*` imports). It is sent directly to remote SSH and Colab machines.
- If you change `src/runr/worker.py` or `pins.json`, run `make sync-pins` so `colab/Colab.ipynb` and all pinned files stay aligned.
- Write a failing test before fixing a bug.
- Do not commit personal hostnames, Tailscale IPs, repository names, or tokens.
- Keep documentation plain and accurate. See [SECURITY.md](SECURITY.md) for the trust model.
