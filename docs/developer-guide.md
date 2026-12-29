# Developer guide

This guide is for anyone changing or maintaining `runr`.
Start with [architecture](architecture.md) for the short map and [SECURITY.md](../SECURITY.md) for what a job can reach.

## Rules every change must keep

Five constraints hold this codebase together. Break one and something subtle fails on a remote machine you do not control.

1. **Zero runtime dependencies.** Controller code uses only Python 3.12+ standard library modules and shells out to `gh`, `ssh`, `tailscale`, `openssl`, `colab`, and `boat` (plus optional `libpq.so.5` via `ctypes` for PostgreSQL HA storage). Ruff, ShellCheck, and `uv` are dev tools only.
2. **`src/runr/worker.py` has no `runr` imports.** It travels as a single file over SSH stdin and into Colab runtimes. `tests/test_pins.py` parses its AST and fails CI on any `runr` or relative import. Keep it compatible with Python 3.10.12+ (the minimum for `tarfile.extractall(..., filter="data")`) and avoid third-party imports; those two limits are enforced by review, not the AST test.
3. **All tests run offline.** No test touches GitHub, Docker Hub, SSH hosts, Tailscale, or Colab. Pass fake callables or put stub binaries on `PATH`; the invite test binds TLS on `127.0.0.1` only.
4. **No secret in `argv`.** Process listings leak arguments to local users. JIT configs and Tailscale auth keys travel over stdin, a FIFO (`/tmp/registration`), a verified TLS socket, or short-lived `0600` files (`runr` sets `umask 0o077`). The four unencrypted files that touch disk are invite tickets, manual Colab handoffs, Colab `job.json` (unlinked before launch), and operator-supplied Tailscale auth keys. Do not add a fifth.
5. **The controller never runs jobs.** `ssh.controller_id()` hashes `/etc/machine-id` with SHA-256. Both `prepare-host.sh` and `REMOTE_WORKER` reject any host with that hash, catching SSH aliases that loop back to the controller. `REMOTE_WORKER` also refuses an empty machine ID, `ciworker`, and hosts with `/opt/ci-worker`.

## Module map

Two thin root scripts ([`runr`](../runr) and [`colab/colab-runner`](../colab/colab-runner)) add `src` to `sys.path` and call `runr.cli:main_entry` and `runr.colab:main_entry`. Wheel installs expose the same two entry points through `pyproject.toml`. Keep logic in `src/runr/`, never in the wrappers.

Solid arrows below are Python imports. Dotted arrows show files shipped as text to other machines or bundles.

```mermaid
flowchart TD
    subgraph entry["Entry points"]
        runr["runr"]
        colabrunner["colab/colab-runner"]
    end

    subgraph controller["Controller package (src/runr/)"]
        cli["cli.py"]
        colab["colab.py"]
        ssh["ssh.py"]
        invite["invite.py"]
        config["config.py"]
        github["github.py"]
        lock["lock.py"]
        install["permanent/install.py"]
        render["permanent/render.py"]
        access["permanent/access.py"]
    end

    subgraph stdlib["Standalone stdlib files"]
        worker["worker.py"]
        trust["trust.py"]
    end

    subgraph remote["Remote execution targets"]
        sshhost["SSH host temp dir"]
        colabvm["Colab VM"]
        invited["Invited worker"]
        supervisor["Permanent supervisor dir"]
    end

    runr --> cli
    colabrunner --> colab
    cli --> ssh & invite & config & github & worker & install
    ssh --> config & github & lock & worker
    invite --> config & github & lock & worker
    colab --> config & github & lock
    install --> config & github & trust & worker & render & access
    lock --> config
    github --> config & trust
    config --> worker

    worker -. "SSH stdin" .-> sshhost
    worker -. "colab upload" .-> colabvm
    worker -. "runr join" .-> invited
    trust -. "copied by render.py" .-> supervisor
```

Notice `trust.py` has zero `runr` imports too. `render.py` copies it directly next to the generated `runner-supervisor.py` so permanent systemd services do not depend on a Python package import path.

## Temporary SSH flow

All temporary modes share `github.pending` and `github.dispatch`. `pending` reads `queued` and `in_progress` workflow runs from the same private repo where both `actor` and `triggering_actor` are trusted, sorts oldest-first by run ID so a new push cannot shadow an older queued job, and requires an exact case-insensitive label set match.

`lock.pool_lock` holds a non-blocking `flock` in `~/.local/state/runr`. SSH mode hashes the target into the lock name so one pool can drive multiple SSH hosts in parallel; invite and Colab modes lock per pool.

```mermaid
sequenceDiagram
    autonumber
    participant U as Operator
    participant C as Controller (ssh.py)
    participant G as GitHub API
    participant H as SSH host
    participant D as Job container

    U->>C: runr remote alex/widget build-host --setup
    C->>C: validate_target and pool_lock
    C->>G: pending (oldest queued run first)
    alt No matching job
        G-->>C: None
        C-->>U: Print runs-on selector and stop
    else Job found
        G-->>C: Job ID
        C->>G: authorize (verify repo trust before touching host)
        opt --setup passed
            C->>H: prepare-host.sh + guard.nft on stdin
            H->>H: Refuse controller, permanent host, or existing containers
            H->>H: Install Docker, public DNS fallback, and ci_guard
            H-->>C: prepared
        end
        C->>H: REMOTE_WORKER (worker.py + Dockerfile on stdin)
        H->>H: Check machine ID, probe, validate, build image if missing
        H-->>C: Capabilities JSON
        C->>G: require_pending, authorize, POST generate-jitconfig
        G-->>C: Runner ID + JIT config
        C->>H: REMOTE_WORKER + JIT config on stdin
        H->>D: docker run (JIT read from stdin, never -e or argv)
        alt Job completes
            D-->>H: Runner.Listener exits, container removed
            H-->>C: Exit 0
        else Error, timeout, or Ctrl+C
            H-->>C: Failure
            C->>G: DELETE registered runner
            C-->>U: Raise original error
        end
    end
```

Three ordering details matter when editing [`src/runr/ssh.py`](../src/runr/ssh.py):

- `authorize` runs right after a queued job is found, before host prep or image build, and runs again inside `dispatch` before registration. Host prep and image build still happen before `dispatch`, so a broken build never leaves an unused registration on GitHub (`test_image_failure_leaves_no_registration` enforces this).
- `ssh.run` catches `BaseException`, so Ctrl+C triggers best-effort `delete_runner`. If the network drops first, `runr cleanup` cleans up later.
- `ssh_command` enforces `BatchMode=yes`, `StrictHostKeyChecking=yes`, and `ClearAllForwardings=yes`, with agent and X11 forwarding disabled. `worker.join` runs containers with `--rm`, `--init`, `--pull=never`, `--cap-drop=ALL`, `--security-opt=no-new-privileges`, `--pids-limit=768`, `--user=runner`, and `--memory-swap` pinned to `--memory`.

Timeouts to keep in mind: SSH connect 12s, host setup 600s, probe with build 1800s (45s without pools), registration wait 90s, job execution 3600s.

## Permanent VPS flow

Permanent mode splits control from execution. The controller runs systemd user timers and supervisors; the worker runs containers behind `ci-control` and `ci_guard`.

```mermaid
flowchart TD
    subgraph controller["Controller (systemd user units)"]
        unit["ci-HOST-worker@ROLE.service"] --> supervisor["runner-supervisor.py"]
        supervisor --> trust["trust.py"]
        timer["ci-HOST-health.timer"] --> health["runner-health.py"]
    end

    gh["GitHub API"]
    trust --> gh
    supervisor -- "create / delete runner" --> gh
    health -- "list runners" --> gh

    pin{"Tailscale node ID, IP, and alias match?"}
    supervisor -- "before every call" --> pin
    pin -- "No" --> stop["Refuse"]
    pin -- "Yes (tailscale ssh)" --> user["ciworker account"]

    subgraph vps["Permanent worker"]
        user -- "sudo -n (single path)" --> control["/usr/local/sbin/ci-control"]
        control --> general["general runner"]
        control --> browser["browser runner"]
        control --> dbrunner["db runner"]
        dbrunner -- "unix:///ci/docker.sock" --> dind["db engine (rootless DinD)"]
        guard["ci-guard.service"] -. "filters egress" .-> general & browser & dind
        images["ci-images.timer"] -- "weekly rebuild (>7d releases)" --> current["runr-ROLE:current"]
    end

    subgraph day2["Day-2 commands (preview unless --apply)"]
        upgrade["--upgrade"] --> recheck["Recheck repos + saved node ID"]
        recheck --> swap["Stage + swap /opt/ci-worker (rollback trap)"]
        swap --> keep["Preserve running containers + /var/lib/ci-worker"]
        keep --> finish["Refresh /etc/infra-manifest, swap controller, restart supervisors"]

        retire["--retire"] --> disable["Disable user units"]
        disable --> clean["Delete offline ci-HOST runners (warn if busy)"]
        clean --> rm["Delete ~/.local/share/runr/HOST"]
    end
```

A few design choices here are easy to break by accident:

- Only the `db` role gets Docker-in-Docker (sharing `engine`'s network namespace over a private Unix socket, with `group_add: ['1000']` only on `db.yaml`). `general` and `browser` never see a Docker socket.
- `runner-supervisor.py` checks container status every 15 seconds and replaces a role after three consecutive offline or unhealthy non-busy polls. Right after starting a fresh container, it exits and lets systemd's `Restart=always` (`RestartSec=15`) relaunch it. Restarting a supervisor never kills an active job container; the new process simply re-attaches via `ci-control status`.
- `ciworker` is excluded from the `docker` group and allowed only `sudo -n /usr/local/sbin/ci-control`. Treat any new flag or subcommand in [`ci-control`](../src/runr/permanent/assets/ci-control) as new root privilege. Because `ciworker` cannot write `/opt/ci-worker`, `--upgrade --apply` requires `--admin USER` (for example `root` or `ubuntu`) on bootstrapped servers.
- `--bootstrap` runs [`access.sh`](../src/runr/permanent/assets/access.sh) across three separate Tailscale SSH sessions: `prepare` loads `inet infra_access` (blocking port 22 outside `lo` and `tailscale0`) and arms a 180-second `systemd-run` rollback timer; `confirm` proves a fresh Tailscale SSH session still connects before making the rule permanent and cancelling the timer; `verify` runs `/usr/local/sbin/infra-verify`. Do not merge `prepare` and `confirm`, or you lose the lockout proof.
- The `/opt/ci-worker` swap during `--upgrade` moves the old directory to `/opt/.ci-worker.prev.*` and moves the staged directory into place. Each rename is atomic, the pair is not, and an `EXIT` trap rolls back if the second move fails.
- `--upgrade` does not remember prior `--arch`, `--browser-repo`, or `--trusted-writer` flags. Repeat the flags you want; omitting `--browser-repo` removes the browser role.

## Invite and Colab flows

Both modes send a single job to a machine that `runr` did not provision over SSH.

```mermaid
sequenceDiagram
    autonumber
    participant C as Controller
    participant G as GitHub API
    participant T as Invited worker
    participant V as Colab VM

    rect rgba(120, 160, 220, 0.15)
        Note over C,T: Tailscale invite (runr offer / runr join)
        C->>C: Generate 1-day P-256 cert, secret, 0600 ticket
        C-->>T: Operator transfers ticket privately
        T->>C: TLS 1.2+ (trust only ticket cert) + secret + caps
        C->>C: Claim once, validate caps, close listener
        loop Poll queue up to 600s
            C->>T: ping
            T-->>C: 1
            C->>G: Check queue and trust
        end
        C->>G: POST generate-jitconfig
        C->>T: Send JIT config over TLS
        T->>T: Run one job (Docker or --mode native --disposable)
    end

    rect rgba(120, 200, 140, 0.15)
        Note over C,V: Google Colab (runr-colab)
        C->>G: Check queue and trust
        C->>C: colab usage (require balance > 0)
        C->>G: Confirm job still queued
        C->>V: colab new -> upload worker.py -> validate + prepare
        C->>G: Re-check trust, POST generate-jitconfig
        C->>V: Upload job.json
        V->>V: Read job.json, unlink it, launch as UID/GID 65534
        V-->>C: Job completes
        C->>V: finally: colab stop
    end
```

Gotchas in these two flows:

- Invite tickets are Base64 JSON (not encrypted) and cannot carry custom Dockerfiles. If the final TLS send fails after registration, `invite.py` attempts to delete the runner on GitHub (use `runr cleanup` if the controller also lost GitHub access).
- Colab checks trust and compute balance before calling `colab new`. If `colab new` fails cleanly, `finally` skips `colab stop` so it never hides the real error; if `colab new` times out (180s), `finally` attempts `colab stop` anyway in case Google already booted the VM.
- `worker.launch` drops to UID/GID `65534` only when started as root (normal on Colab). On failures before `launch`, `colab.run` deletes the GitHub registration; once `launch` starts, it leaves the registration alone so it cannot kill a running job.

## Network guard and custom Dockerfiles

[`guard.nft`](../src/runr/assets/guard.nft) creates `table inet ci_guard`, dropping host-bound packets from `docker0` and `br-*`, dropping container egress to `tailscale0` and reserved/private CIDRs (`10.0.0.0/8`, `100.64.0.0/10`, `169.254.0.0/16`, `172.16.0.0/12`, `192.168.0.0/16`, loopback, multicast, IPv6 ULA/link-local/mapped), and dropping new inbound connections to containers. Public internet traffic remains open, and custom-named Docker bridges are not matched.

Two host details keep `ci_guard` working: `prepare-host.sh` and `bootstrap.sh` write public DNS (`1.1.1.1`, `8.8.8.8`) into `/etc/docker/daemon.json` when creating it so private cloud resolvers or MagicDNS do not break containers, and `ci-guard.service` declares `After=local-fs.target nftables.service` so Debian/Ubuntu's default `flush ruleset` never wipes `ci_guard` on boot.

For custom Dockerfiles (`"dockerfile"` in `pools.json`), `config._resolve_dockerfile` opens the file with `O_NOFOLLOW | O_NONBLOCK`, requires a regular non-empty file under 64 KiB, and tags the image `runr-custom-<12-char-sha256>:<runner-version>`. `ssh._sanitize_pool` strips the controller path before shipping the pool JSON, and `worker.prepare_image` builds in an empty temporary directory containing only `Dockerfile` (so local `COPY` statements do not work).

## Pin governance and release pipeline

Edit pinned versions and checksums only in [`pins.json`](../pins.json), then run `make sync-pins`. Never hand-edit copied hashes in target files.

```mermaid
flowchart TD
    pins["pins.json"] --> apply["scripts/sync-pins.py --apply"]
    apply --> targets["Target files (pyproject, __init__, worker, scripts, db.yaml, colab README)"]
    targets -- "SHA-256 of worker.py" --> notebook["colab/Colab.ipynb"]

    targets & notebook --> check["sync-pins.py --check"]
    check --> testpins["tests/test_pins.py"]
    check & testpins --> ci["ci.yml (test 3.12/3.13, package, lint, secrets -> ci-passed)"]

    ci -. "push tag vX.Y.Z" .-> release["release.yml"]
    release --> assets["Check tag + tests -> tarball, wheel, sdist, checksums.txt -> attestation -> GitHub release"]

    weekly["upstream-check.yml (Mondays)"] --> up["sync-pins.py --check --upstream"]
    up -. "manual review" .-> pins
```

`sync-pins.py --apply` calculates `worker.py`'s SHA-256 last and writes it into `colab/Colab.ipynb`. That is why any edit to `worker.py` (even formatting or a comment) requires `make sync-pins` or `make format`.

Only `--upstream` touches the network: a changed Docker or Tailscale GPG key fails the check (verify key rotations against a second official source before updating `pins.json`), while an `actions/runner` release older than 7 days prints a warning. `permanent/assets/update.sh` applies the same 7-day soak window.

## Common changes

**Add a CLI subcommand.** Put a `NAME_main(argv)` function (using `argparse` with `prog="runr NAME"`) in the owning module, keep the logic in a testable helper that accepts injected callables (like `github.cleanup_main` / `github.cleanup_stale`), wire it into `cli.main`'s `commands` dict and help text, default mutating commands to preview unless `--apply` is passed, and add tests in `tests/test_cli.py`. If you add a new module or asset file, add it to the file check list in [`install.sh`](../install.sh) (and `pyproject.toml` `package-data` if it introduces a new asset folder).

**Add a pool option.** Add it to `DEFAULTS` (or the `unknown` allowlist in `config.load_pool` if optional), validate it in `worker.validate_pool` using `pool.get` with a default so older tickets stay valid, check host limits in `worker.validate`, pass it as separate list elements in `worker.join`, run `make sync-pins`, and update [`pools.example.json`](../pools.example.json).

**Modify `src/runr/worker.py`.** Keep it stdlib-only and Python 3.10.12+ compatible. Check string callers (`REMOTE_WORKER` in `ssh.py`, `setup`/`launch` snippets in `colab.py`, and `colab/Colab.ipynb`) before renaming functions; they look up attributes by name. Do not pass extra environment variables in `launch` or `runtime_env`. Run `make sync-pins` and `make check`, and commit `worker.py` and `colab/Colab.ipynb` together.

**Write an offline test.** Follow the existing patterns in `tests/`: pass fake callables (`read`, `gh`, `command`, `queue`, `issue`), drop stub scripts on `PATH` in a `TemporaryDirectory` for end-to-end CLI tests, test failure paths (including runner deletion after registration), and use fake names like `alex/widget` and `build-01`. Use a temporary `HOME` whenever a test writes user files.

**Cut a release.** Bump `app_version` in `pins.json`, run `make sync-pins`, update `CHANGELOG.md`, run `make check` and the wheel smoke test below, merge to `main`, confirm `ci-passed` is green, then push tag `vX.Y.Z`. `release.yml` checks that the tag matches `runr.__version__`, runs all tests, builds the source tarball, wheel, sdist, and `checksums.txt`, attests build provenance, and publishes the GitHub release. Verify with `RUNR_VERSION=vX.Y.Z` on `install.sh`.

## Local development

No virtualenv is needed for a source checkout (`./runr --help`, `./runr doctor`, `./colab/colab-runner --help`).

```sh
make test          # PYTHONPATH=src python3 -B -m unittest -v
make check-pins    # verify pins.json + Colab.ipynb SHA-256
make sync-pins     # apply pins.json + update Colab.ipynb SHA-256
make lint          # Ruff, bash -n, ShellCheck, docker compose config
make format        # ruff format + sync-pins
make check         # check-pins + lint + test
make build         # uv build (wheel + sdist into dist/)
make clean         # remove dist/, build/, *.egg-info, .ruff_cache
```

Run a single test file or case while iterating:

```sh
PYTHONPATH=src python3 -B -m unittest -v tests.test_remote
PYTHONPATH=src python3 -B -m unittest -v tests.test_remote.Remote.test_ssh_handoff
```

When changing packaging, entry points, or assets, verify the built wheel outside the checkout (a checkout can hide missing package data):

```sh
make build
uv venv /tmp/runr-smoke && uv pip install --python /tmp/runr-smoke/bin/python dist/runr-*.whl
(cd /tmp && /tmp/runr-smoke/bin/runr --version && /tmp/runr-smoke/bin/runr workflow alex/widget && /tmp/runr-smoke/bin/runr-colab alex/widget --workflow)
```

Before opening a PR, check that `make check` passes, `worker.py` matches `Colab.ipynb`, new files are listed in `install.sh`, no secret reaches `argv` or error messages, and remote script changes have been tested on a disposable VM.
