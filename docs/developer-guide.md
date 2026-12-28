# Developer guide

This guide is for people who change or maintain `runr`.
It explains how the code works, which rules every change must keep, and how to extend, test and release it.

Read [architecture](architecture.md) first for the short overview and [SECURITY.md](../SECURITY.md) for what a job can access.
The operator guides are [SSH](ssh.md), [permanent VPS](permanent.md), [invite](invite.md), [Colab](../colab/README.md), [upgrading](upgrading.md) and [troubleshooting](troubleshooting.md).

## Contents

- [Terms](#terms)
- [Design invariants and hard constraints](#design-invariants-and-hard-constraints)
- [Codebase layout](#codebase-layout)
- [Job lookup and registration](#job-lookup-and-registration)
- [Temporary SSH flow](#temporary-ssh-flow)
- [Permanent VPS flow](#permanent-vps-flow)
- [Invite and Colab flows](#invite-and-colab-flows)
- [Pin governance and release pipeline](#pin-governance-and-release-pipeline)
- [Security invariants and trust boundaries](#security-invariants-and-trust-boundaries)
- [Extension recipes](#extension-recipes)
- [Local development and verification](#local-development-and-verification)

## Terms

| Term | Meaning |
| --- | --- |
| Controller | The machine that runs `runr` and holds your `gh` login. |
| Worker | The machine that runs the job. It never receives your `gh` login. |
| JIT config | The Just-In-Time runner registration from GitHub. It is a secret and is good for one job. |
| Pool | A repository plus its image, limits and labels. `config.load_pool` returns it as a plain `dict`. |
| Capabilities | The CPU, memory, disk, GPU, Docker and architecture facts that `worker.probe` returns. |
| Role | A permanent runner type: `general`, `browser` or `db`. |

## Design invariants and hard constraints

Keep these rules in every change. If a change must break one, discuss it in an issue first.

### Python standard library only

`pyproject.toml` sets `requires-python = ">=3.12"` and `dependencies = []`.
Controller code imports only the Python 3.12 standard library and `runr` itself.
It calls external tools such as `gh`, `ssh`, `tailscale`, `openssl` and `colab` as subprocesses.
Ruff, ShellCheck and uv are development tools. They are not installed with `runr`.

### `worker.py` has no `runr` imports

`runr` sends [`src/runr/worker.py`](../src/runr/worker.py) to remote machines as a single file, so the file cannot import anything from `runr`.
`test_worker_module_has_zero_internal_imports` in [`tests/test_pins.py`](../tests/test_pins.py) parses the file with `ast` and rejects both `runr` imports and relative imports.

Two related limits have no such test, so check them in review:

- Do not import third-party modules in `worker.py`. The test looks only for `runr` and relative imports.
- Keep the code compatible with Python 3.10.12 or later. Workers can run an older Python than the controller. `prepare` needs the `filter="data"` argument of `tarfile.extractall`, which sets the 3.10.12 minimum.

### Tests run offline

No test contacts GitHub, Docker Hub, an SSH host, Tailscale or Colab.
Tests pass fake callables or put stub programs on `PATH`.
The invite tests open a real TLS connection, but only on `127.0.0.1`.
Some tests call the local `bash`, `openssl` and `docker compose config` programs.

### Secrets stay off command lines

A process list shows command arguments to other users, so no secret goes in `argv`. Each secret has a fixed route:

| Secret | Route |
| --- | --- |
| JIT config from GitHub | The request body goes to `gh api --input -` on stdin. The response comes back on stdout. |
| JIT config to an SSH host | JSON on the stdin of `ssh`, then the stdin of `docker run`. |
| JIT config to a permanent worker | The stdin of `tailscale ssh`, then `ci-control`, then the FIFO `/tmp/registration`. |
| JIT config to an invited worker | The TLS connection, after the worker proves it holds the ticket. |
| JIT config to Colab | A mode `0600` `job.json`, uploaded with the Colab CLI and unlinked before the job starts. |
| Tailscale auth key | Read from an owner-only file by `read_auth_key`, sent on stdin, then used as `--auth-key=file:/dev/stdin`. |

Most routes never write the secret to disk. The exceptions are:

- The invite ticket from `runr offer --output`
- The Colab handoff from `runr-colab --manual --output`
- The temporary `job.json` on the controller and in the Colab VM
- The Tailscale auth key file that the operator creates

These files are not encrypted. `runr` protects them with owner-only permissions, a short life, or both.
`main_entry` also sets umask `0o077`. Do not write a secret to any other file.

### The controller never runs jobs

`ssh.controller_id` returns the SHA-256 of `/etc/machine-id`.
Both `prepare-host.sh` and the remote bootstrap `REMOTE_WORKER` in [`src/runr/ssh.py`](../src/runr/ssh.py) compare that hash with the target's own machine ID and refuse a match.
This catches an SSH alias that points back to the controller, which `validate_target` does not detect.
`REMOTE_WORKER` also refuses an empty machine ID, the `ciworker` user, and any host that has `/opt/ci-worker`.

## Codebase layout

### Entry points

There is no `src/runr/__main__.py`. Use one of these:

| Entry point | Calls | Use |
| --- | --- | --- |
| [`runr`](../runr) | `runr.cli:main_entry` | Run from a checkout. It adds `src` to `sys.path`. |
| [`colab/colab-runner`](../colab/colab-runner) | `runr.colab:main_entry` | Run the Colab command from a checkout. |
| Console script `runr` | `runr.cli:main_entry` | Installed by the wheel. |
| Console script `runr-colab` | `runr.colab:main_entry` | Installed by the wheel. |

Do not add logic to the two checkout scripts. Put it in `src/runr`.

### Controller modules

| Module | Responsibility | Main symbols |
| --- | --- | --- |
| [`__init__.py`](../src/runr/__init__.py) | Version and package paths | `__version__`, `PACKAGE_ROOT`, `ASSETS` |
| [`cli.py`](../src/runr/cli.py) | Command routing, `doctor`, `uninstall`, error text | `main`, `main_entry` |
| [`config.py`](../src/runr/config.py) | Pool loading, defaults, labels, custom Dockerfile checks, workflow text | `DEFAULTS`, `load_pool`, `labels`, `workflow` |
| [`github.py`](../src/runr/github.py) | Queue lookup, authorization, JIT config creation, status, cleanup | `pending`, `authorize`, `dispatch`, `delete_runner` |
| [`trust.py`](../src/runr/trust.py) | Repository trust rules | `owner_only`, `verify` |
| [`lock.py`](../src/runr/lock.py) | One controller process per pool | `pool_lock` |
| [`ssh.py`](../src/runr/ssh.py) | Host setup, probe, remote Docker job | `validate_target`, `setup`, `run`, `REMOTE_WORKER` |
| [`invite.py`](../src/runr/invite.py) | One-time TLS invitation | `Invite`, `offer` |
| [`colab.py`](../src/runr/colab.py) | Colab session automation and manual handoff | `detect_auth`, `run` |
| [`worker.py`](../src/runr/worker.py) | Everything that runs on a temporary worker | `probe`, `validate`, `prepare`, `launch`, `join` |

### Temporary worker assets

| File in `src/runr/assets` | Responsibility |
| --- | --- |
| [`prepare-host.sh`](../src/runr/assets/prepare-host.sh) | Installs Docker and the firewall on a fresh SSH host |
| [`guard.nft`](../src/runr/assets/guard.nft) | `ci_guard` firewall rules, shared with the permanent worker |
| [`images/general.Dockerfile`](../src/runr/assets/images/general.Dockerfile) | Default job image |
| [`images/browser.Dockerfile`](../src/runr/assets/images/browser.Dockerfile) | Job image with Playwright system libraries |

### Permanent worker modules and assets

| File in `src/runr/permanent` | Runs on | Responsibility |
| --- | --- | --- |
| [`install.py`](../src/runr/permanent/install.py) | Controller | Arguments and the preview, install, upgrade and retire operations |
| [`render.py`](../src/runr/permanent/render.py) | Controller | Builds every controller and worker file in memory |
| [`access.py`](../src/runr/permanent/access.py) | Controller | Runs the three SSH lockdown phases |
| [`assets/supervisor.py.in`](../src/runr/permanent/assets/supervisor.py.in) | Controller | Keeps one runner ready for each role |
| [`assets/health.py.in`](../src/runr/permanent/assets/health.py.in) | Controller | Reports runner states each minute |
| [`assets/bootstrap.sh`](../src/runr/permanent/assets/bootstrap.sh) | Worker | Prepares a fresh VPS and joins the tailnet |
| [`assets/worker.sh.in`](../src/runr/permanent/assets/worker.sh.in) | Worker | Installs or upgrades `/opt/ci-worker` |
| [`assets/ci-control`](../src/runr/permanent/assets/ci-control) | Worker | The only command `ciworker` can run with sudo |
| `assets/{general,browser,db}.yaml` | Worker | One Compose file per role |
| `assets/{general,browser,db}.conf` | Worker | `systemd-tmpfiles` rules that recreate job folders |
| [`assets/access.sh`](../src/runr/permanent/assets/access.sh) | Worker | Blocks public SSH, with an automatic rollback |
| [`assets/verify.sh`](../src/runr/permanent/assets/verify.sh) | Worker | Checks the lockdown each hour |
| [`assets/update.sh`](../src/runr/permanent/assets/update.sh) | Worker | Rebuilds runner images each week |

### Repository support files

| File | Responsibility |
| --- | --- |
| [`pins.json`](../pins.json) | The one place to edit pinned versions, digests and key hashes |
| [`scripts/sync-pins.py`](../scripts/sync-pins.py) | Checks pins, copies them to target files, or compares them with upstream |
| [`install.sh`](../install.sh) | Downloads, verifies and installs a release |
| [`colab/Colab.ipynb`](../colab/Colab.ipynb) | Manual Colab handoff. It verifies the SHA-256 of `worker.py` before it runs the file. |
| [`pools.example.json`](../pools.example.json) | Example pools, also used by the tests |

### Module dependencies

A solid arrow is a Python import. A dotted arrow is a file copied to another machine or folder.
The diagram leaves out `__init__.py`.

```mermaid
flowchart TD
    subgraph entry["Entry points"]
        runr["runr"]
        colabrunner["colab/colab-runner"]
    end

    subgraph controller["Controller package"]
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

    subgraph stdlib["Standard library only"]
        worker["worker.py"]
        trust["trust.py"]
    end

    subgraph remote["Other places the files run"]
        sshhost["SSH host temporary folder"]
        colabvm["Colab VM"]
        invited["Invited worker"]
        supervisor["Permanent supervisor bundle"]
    end

    runr --> cli
    colabrunner --> colab
    cli --> ssh
    cli --> invite
    cli --> config
    cli --> github
    cli --> worker
    cli --> install
    ssh --> config
    ssh --> github
    ssh --> lock
    ssh --> worker
    invite --> config
    invite --> github
    invite --> lock
    invite --> worker
    colab --> config
    colab --> github
    colab --> lock
    install --> config
    install --> github
    install --> trust
    install --> worker
    install --> render
    install --> access
    lock --> config
    github --> config
    github --> trust
    config --> worker

    worker -. "sent as text on SSH stdin" .-> sshhost
    worker -. "uploaded by the Colab CLI" .-> colabvm
    worker -. "runr join" .-> invited
    trust -. "copied by render.py" .-> supervisor
```

`worker.py` and `trust.py` have no arrows to other modules. Do not add imports from `runr` to them:

- `worker.py` must run without the rest of the package.
- `trust.py` also runs as a script beside the permanent supervisor, so it needs no `runr` install at that path.

## Job lookup and registration

All temporary modes use the same functions in [`src/runr/github.py`](../src/runr/github.py).

`pending(pool)` finds the next job:

1. It reads `queued` and `in_progress` workflow runs.
2. It keeps runs from the same private repository where both `actor` and `triggering_actor` are trusted. Without `trusted_writers`, only the repository owner is trusted.
3. It sorts by run ID, so the oldest run comes first.
4. It returns the lowest matching job ID from the first run that has one. The job labels must equal `config.labels(pool)` as a set, without regard to letter case. An extra or missing label is not a match.

`dispatch(pool, ...)` then creates the registration:

1. It waits for a job, with up to 30 seconds between checks.
2. It calls `authorize`, which applies the trust rules to live GitHub data.
3. It checks that the job is still queued and that an invited worker is still alive.
4. It posts to `repos/OWNER/REPO/actions/runners/generate-jitconfig`. The runner name is `runr-LABEL-` plus 12 random hex characters.
5. It passes the new runner ID to the `on_registered` callback, so the caller can delete the runner if a later step fails.

GitHub gives the job to any online runner with matching labels. `expected_job` does not reserve the job. It only checks that the job is still queued.
If the job leaves the queue first, the command stops with `Job N left the queue`.

`lock.pool_lock` takes a non-blocking `flock` in `~/.local/state/runr`.
`runr remote` adds the target to the lock name, so one pool can use several SSH hosts at the same time.
`runr offer` and `runr-colab` lock only the pool.

## Temporary SSH flow

`ssh.main` parses the command, loads the pool, takes the lock and calls `ssh.run`.
If no job is queued, `ssh.run` returns before it opens an SSH connection.

```mermaid
sequenceDiagram
    autonumber
    participant U as Operator
    participant C as Controller ssh.py
    participant G as GitHub API
    participant H as SSH host
    participant D as Job container

    U->>C: runr remote alex/widget build-host --setup
    C->>C: validate_target and pool_lock
    C->>G: pending reads runs, oldest first
    alt No matching job
        G-->>C: No job
        C-->>U: Print the runs-on line and stop
    else Job found
        G-->>C: Job ID
        opt --setup was passed
            C->>H: prepare-host.sh with guard.nft on stdin
            H->>H: Refuse controller, permanent worker or existing containers
            H->>H: Install Docker, DNS fallback and ci_guard
            H-->>C: prepared
        end
        C->>H: REMOTE_WORKER with worker.py and Dockerfile on stdin
        H->>H: Check machine ID, probe, validate, build image if missing
        H-->>C: Capabilities as JSON
        C->>G: require_pending checks the job again
        C->>G: authorize checks repository trust
        C->>G: POST generate-jitconfig
        G-->>C: Runner ID and JIT config
        C->>H: REMOTE_WORKER with JIT config on SSH stdin
        H->>D: docker run with JIT config on stdin
        alt Job finishes
            D-->>H: Listener exits and the container is removed
            H-->>C: Exit 0
        else SSH, Docker or controller failure
            H-->>C: Error, timeout or interrupt
            C->>G: DELETE the registered runner
            C-->>U: Raise the original error
        end
    end
```

Keep this behavior when you edit the flow:

- **Preparation comes before trust.** `ssh.run` checks trust inside `dispatch`, after `prepare_host` and `check_host`. An untrusted repository can cause host setup, but it never gets a registration.
- **Registration comes last.** The image builds before `dispatch`, so a failed build does not leave a runner registered. `test_image_failure_leaves_no_registration` protects this order.
- **Cleanup also runs on Ctrl+C.** `ssh.run` catches `BaseException` and deletes the runner. `delete_runner` returns `False` if the API call fails. If that happens, use `runr cleanup`.
- **`REMOTE_WORKER` runs with `python3 -IB -c`.** The files live in a `TemporaryDirectory` on the host and are deleted when the command ends.

| Step | Limit | Defined in |
| --- | --- | --- |
| SSH connection | 12 s | `ssh_command` |
| Host preparation | 600 s | `prepare_host` |
| Probe with image build | 1800 s | `send_worker` |
| Probe with no pool | 45 s | `send_worker` |
| Wait for registration | 90 s | `ssh.run` |
| Complete job | 3600 s | `send_worker` |

`ssh_command` sets `BatchMode=yes`, `StrictHostKeyChecking=yes` and `ClearAllForwardings=yes`. It also turns off agent forwarding, X11 forwarding and connection sharing.
`runr` never accepts a new host key for you.

`worker.join` starts the container with `--rm`, `--init`, `--pull=never`, `--cap-drop=ALL`, `--security-opt=no-new-privileges`, `--pids-limit=768` and `--user=runner`.
It sets `--memory-swap` equal to `--memory`, so the job gets no extra swap.

## Permanent VPS flow

A permanent install uses two machines. The controller has the GitHub login and decides when to register a runner. The worker runs the containers. The supervisor on the controller starts, checks and resets them through `ci-control`.

```mermaid
flowchart TD
    subgraph controller["Controller, systemd user units"]
        unit["ci-HOST-worker@ROLE.service"]
        supervisor["runner-supervisor.py"]
        trust["trust.py"]
        timer["ci-HOST-health.timer"]
        health["runner-health.py"]
        unit --> supervisor
        supervisor --> trust
        timer --> health
    end

    gh["GitHub API"]
    trust --> gh
    supervisor -- "create or delete runner" --> gh
    health -- "list runners" --> gh

    pin{"Tailscale node ID, IP and alias match?"}
    supervisor -- "before every remote call" --> pin
    pin -- "No" --> stop["Refuse"]
    pin -- "Yes, tailscale ssh" --> user["ciworker account"]

    subgraph vps["Permanent worker"]
        user -- "sudo -n, one allowed path" --> control["/usr/local/sbin/ci-control"]
        control --> general["general runner"]
        control --> browser["browser runner"]
        control --> dbrunner["db runner"]
        dbrunner -- "private Unix socket" --> dind["db engine, rootless DinD"]
        guard["ci-guard.service"] -. "filters traffic" .-> general
        guard -.-> browser
        guard -.-> dind
        images["ci-images.timer"] -- "weekly rebuild" --> current["runr-ROLE:current images"]
    end

    subgraph day2["Day-2 operations, preview unless --apply"]
        upgrade["--upgrade"]
        retire["--retire"]
    end

    upgrade --> recheck["Recheck repositories and saved node ID"]
    recheck --> swap["Stage and swap /opt/ci-worker, roll back on failure"]
    swap --> keep["Keep job containers and /var/lib/ci-worker"]
    keep --> manifest["Refresh /etc/infra-manifest"]
    manifest --> bundle["Swap controller files, restart supervisors, wait for health"]

    retire --> disable["Disable user units"]
    disable --> delete["Delete offline ci-HOST runners, warn about busy ones"]
    delete --> remove["Remove the saved controller folder"]
    remove --> manual["Operator cleans the worker"]
```

### Roles

| Role | Repository flag | Labels end with | Docker access |
| --- | --- | --- | --- |
| `general` | `--repo` | Repository name | None |
| `browser` | `--browser-repo` | Browser repository name | None |
| `db` | `--repo` | Repository name plus `-db` | Its own rootless Docker engine |

Only the `db` role has Docker-in-Docker. Its runner shares the network of the `engine` service and reaches it at `unix:///ci/docker.sock`.
The `general` and `browser` containers have no Docker socket. No role can access the host socket.
Permanent mode does not read `pools.json`.

### Install

`install` in [`src/runr/permanent/install.py`](../src/runr/permanent/install.py) runs these steps:

1. Check each repository and the controller's systemd linger setting.
2. With `--bootstrap ADMIN@IP`, run `bootstrap.sh` over the provider's SSH.
3. Resolve the Tailscale peer and record its node ID with `pin_node`.
4. Render the files and save them in `~/.local/share/runr/HOST`.
5. Run `install-worker.sh` on the worker.
6. With `--bootstrap`, restrict SSH with `access.secure`. On a server you prepared yourself, you must restrict SSH yourself.
7. Link and start the user units, then wait up to 150 seconds for healthy runners.

### Supervisor loop

`ci-HOST-worker@ROLE.service` runs `runner-supervisor.py ROLE`. It first asks `ci-control` for the role's status.

If no runner container is running, `start(role)`:

1. Runs the bundled `trust.py`.
2. Calls `ci-control ROLE reset`, which deletes the last job's containers, volumes and folders.
3. Creates a JIT config for `ci-HOST-ROLE-job-` plus 8 random hex characters.
4. Calls `ci-control ROLE start NAME` with the JIT config on stdin. If this fails, it deletes the runner.

The process then exits. The unit has `Restart=always` and `RestartSec=15`, so systemd starts it again after 15 seconds.

If a runner container is running, the supervisor checks its name and polls it every 15 seconds. When the container stops, the supervisor starts a new one.
After three offline or unhealthy polls in a row, it replaces the runner, unless the runner is busy.
Because it watches a container that already runs, you can restart the supervisor without stopping a job.

### Upgrade and retire

`--upgrade` and `--retire` print a preview unless you add `--apply`.

`upgrade` compares the new files with the saved ones, so the preview works offline. With `--apply`, it:

1. Repeats the repository checks and refuses a changed node ID.
2. Sends the worker script to an administrator account. `ciworker` has restricted sudo, so pass `--admin USER`.
3. Stages the new files on the same file system, moves `/opt/ci-worker` to `/opt/.ci-worker.prev.*`, then moves the new folder in place.
4. Refreshes `ci-control`, the systemd units, the firewall rules and, if it exists, `/etc/infra-manifest`.
5. Swaps the controller files, restarts the supervisors and waits for health.

Each move in step 3 is atomic, but the pair is not. An `EXIT` trap restores the old folder if the second move fails.
The upgrade does not stop containers or touch `/var/lib/ci-worker`, so running jobs continue.

An upgrade does not remember `--arch`, `--browser-repo` or `--trusted-writer`. Pass the same options again. If you leave out `--browser-repo`, the upgrade removes the browser role.

`retire` cleans only the controller and GitHub. It leaves busy runners alone. The preview prints the commands that clean the worker, so save them before you add `--apply`.

## Invite and Colab flows

Both flows end with one job on a machine that `runr` did not prepare over SSH.

```mermaid
sequenceDiagram
    autonumber
    participant C as Controller
    participant G as GitHub API
    participant T as Invited worker
    participant V as Colab VM

    rect rgba(120, 160, 220, 0.15)
        Note over C,T: Tailscale invite, runr offer and runr join
        C->>C: Create one-day certificate, secret and 0600 ticket file
        C-->>T: Operator moves the ticket privately
        T->>C: TLS 1.2 or later, trust only the ticket certificate
        T->>C: Secret and capabilities
        C->>C: Claim once, check expiry and resources, close listener
        loop Until a job is ready, up to 600 s
            C->>T: ping
            T-->>C: 1
            C->>G: Check queue and trust
        end
        C->>G: POST generate-jitconfig
        C->>T: JIT config over TLS
        T->>T: Run one job in Docker or native mode
    end

    rect rgba(120, 200, 140, 0.15)
        Note over C,V: Google Colab, runr-colab
        C->>G: Check queue and trust
        C->>C: colab usage, stop unless the balance is above zero
        C->>G: Check the job is still queued
        C->>V: colab new
        C->>V: Upload worker.py
        C->>V: Validate resources and prepare the runner
        C->>G: Check trust again, then POST generate-jitconfig
        C->>V: Upload job.json
        V->>V: Read job.json, then unlink it
        V->>V: Launch the listener as UID and GID 65534
        V-->>C: Job result
        C->>V: finally, colab stop
    end
```

### Invite details

- `invite.main` accepts only a `127.0.0.1` or `100.64.0.0/10` address.
- `openssl` creates a P-256 certificate that names that address. The private key exists in a temporary folder until Python loads it.
- The ticket is URL-safe Base64 JSON with the host, port, certificate, secret and pool. Base64 is not encryption, so treat the file as a password. `runr` refuses to write it inside the checkout.
- `Invite.claim` compares the secret with `compare_digest` and accepts one claim.
- An invite cannot use a custom Dockerfile, because the ticket carries no build file.
- `worker.receive` waits up to 900 seconds for the JIT config and answers each ping.
- Native mode needs `--disposable`. It has no container around the job.
- If the final TLS send fails after registration, `invite.py` does not delete the runner. Use `runr cleanup`.

### Colab details

- `colab.run` checks the queue and trust before it spends Colab credit.
- `worker.launch` uses UID and GID `65534` with no extra groups when it starts as root, which is the normal Colab case. Without root, it keeps the current user.
- `worker.runtime_env` passes only `HOME`, `PATH` and `LANG`. `launch` adds the JIT config.
- If a step fails before launch, `colab.run` deletes the runner registration. After launch starts, it leaves the registration alone because the job may already have it.
- The `finally` block stops the session if it started, or if `colab new` timed out and may have started one.
- `--manual --output FILE` writes a handoff file for [`Colab.ipynb`](../colab/Colab.ipynb) and does not use the Colab CLI.

| Colab step | Limit |
| --- | --- |
| `colab usage` | 60 s |
| `colab new` | 180 s |
| Upload | 90 s |
| Validate and prepare | 300 s |
| Wait for registration | 90 s |
| Job | 2700 s |

## Pin governance and release pipeline

[`pins.json`](../pins.json) is the source for pinned versions and hashes. Do not edit a copied value in its target file.

```mermaid
flowchart TD
    pins["pins.json"]
    apply["sync-pins.py --apply"]
    pins --> apply

    subgraph targets["Files with copied pins"]
        project["pyproject.toml"]
        init["src/runr/__init__.py"]
        worker["src/runr/worker.py"]
        prepare["assets/prepare-host.sh"]
        bootstrap["permanent/assets/bootstrap.sh"]
        db["permanent/assets/db.yaml"]
        readme["colab/README.md"]
    end

    apply --> project
    apply --> init
    apply --> worker
    apply --> prepare
    apply --> bootstrap
    apply --> db
    apply --> readme
    worker -- "SHA-256 of the final file" --> notebook["colab/Colab.ipynb"]

    targets --> check["sync-pins.py --check"]
    notebook --> check
    check --> testpins["tests/test_pins.py"]
    check --> ci["ci.yml"]
    testpins --> ci

    subgraph jobs["CI jobs"]
        test["test on Python 3.12 and 3.13"]
        package["package and smoke test"]
        lint["lint"]
        secrets["secrets"]
    end

    ci --> test
    ci --> package
    ci --> lint
    ci --> secrets
    test --> passed["ci-passed"]
    package --> passed
    lint --> passed
    secrets --> passed

    passed -. "maintainer pushes tag vX.Y.Z" .-> release["release.yml"]
    release --> verify["Check pins, tag and tests"]
    verify --> assets["Source archive, wheel, sdist and checksums.txt"]
    assets --> attest["Build provenance attestation"]
    attest --> publish["GitHub release"]

    upstream["upstream-check.yml, weekly"] --> compare["sync-pins.py --check --upstream"]
    compare -. "maintainer reviews" .-> pins
```

| `pins.json` key | Copied to |
| --- | --- |
| `app_version` | `pyproject.toml`, `src/runr/__init__.py` |
| `actions_runner` | `VERSION` and `DIGESTS` in `src/runr/worker.py` |
| `docker_gpg_sha256` | `prepare-host.sh`, `bootstrap.sh` |
| `tailscale_gpg_sha256` | `bootstrap.sh` |
| `dind_rootless_image` | `src/runr/permanent/assets/db.yaml` |
| `colab_cli_version` | `colab/README.md` |

The hash of `worker.py` is not in `pins.json`. `sync-pins.py --apply` calculates it last, after it writes the runner pins, and stores it in `colab/Colab.ipynb`.
This is why any change to `worker.py`, even a comment, needs `make sync-pins`.

`--upstream` is the only mode that uses the network. A changed Docker or Tailscale key is an error. A newer Actions runner that is more than 7 days old is a warning.
The permanent worker uses the same 7-day limit. `update.sh` ignores a runner release that is less than 7 days old.

The dotted line from CI to release is a maintainer step. `release.yml` does not check that `ci.yml` passed. It runs its own pin check and tests, and it needs the tag to equal `v` plus `runr.__version__`.

## Security invariants and trust boundaries

### Repository trust

[`src/runr/trust.py`](../src/runr/trust.py) has two modes. `github.authorize` uses `verify` if the pool has `trusted_writers`, and `owner_only` if it does not.

| Check | `owner_only` | `verify` |
| --- | --- | --- |
| Repository is private | Yes | Yes |
| Repository has no forks | Yes | Yes |
| Forking is disabled | Not checked | Required |
| Owner | Personal account that equals the `gh` login | Any account |
| Collaborators | The owner only | Every user with push or admin access is in the list |

Both checks read live data before each registration. They limit who can start a job. They do not inspect workflow code or dependencies, so a trusted writer can still run anything inside the job.

The permanent supervisor runs its own copy of `trust.py`. After you change that file, existing permanent installs keep the old rules until you run `--upgrade --apply`.

### Worker network guard

[`guard.nft`](../src/runr/assets/guard.nft) creates the table `inet ci_guard`:

- `input` drops traffic from `docker0` and `br-*` to the host.
- `container_egress` drops traffic to `tailscale0`, private, carrier-grade NAT, link-local, loopback, multicast and other reserved addresses.
- `forward` applies `container_egress` to container traffic and drops new connections into containers.

Public addresses stay reachable. The guard does not stop a job from sending data to the internet.
The rules match interface names, so a Docker network with a custom bridge name is not covered.

`runr` also changes two host settings because of the guard:

- **Docker uses public DNS servers.** The guard blocks private addresses, and a host's normal DNS server often has one. `prepare-host.sh` and `bootstrap.sh` write `/etc/docker/daemon.json` with `1.1.1.1` and `8.8.8.8`. They do this only if the file does not exist.
- **The guard loads before Docker.** The default `/etc/nftables.conf` clears all rules. `ci-guard.service` uses `After=nftables.service`, so it loads the guard after that reset. `Before=docker.service` loads the rules before any container starts. `RequiredBy=docker.service` stops Docker from starting if the rules fail to load.

### JIT delivery

- A temporary Docker job reads one line from stdin with `read -r`, exports it and uses `exec` to start `Runner.Listener`.
- A permanent job container creates `/tmp/registration` with `mkfifo` and waits up to 120 seconds. `ci-control` copies its stdin to that FIFO.
- The Colab launch code reads `/content/job.json` and unlinks it before it calls `launch`.

In each case, the listener gets the value in the environment variable `ACTIONS_RUNNER_INPUT_JITCONFIG`.
It never appears in `docker inspect`, because `runr` does not pass it with `docker run -e`.

### Permanent SSH lockdown

A `--bootstrap` install calls `access.secure`, which runs `access.sh` in three separate Tailscale SSH sessions:

1. **`prepare`** loads the table `inet infra_access`, which blocks TCP port 22 except on `lo` and `tailscale0`. It also starts `infra-access-rollback`, a timer that deletes the table after 180 seconds.
2. **`confirm`** proves that a new session still works. It needs the rollback timer to be active, makes the rules permanent, stops the timer and writes `/etc/infra-manifest`.
3. **`verify`** runs `/usr/local/sbin/infra-verify`. A timer repeats this check each hour.

If you lose access after step 1, wait for the rollback. Do not merge the phases. The new SSH connection in `confirm` proves that you are not locked out.

### Permanent command boundary

`ciworker` is not in the `docker` group. Its sudoers rule allows only `/usr/local/sbin/ci-control`.
`ci-control` runs Docker with a cleared environment, accepts only fixed role and action names, and checks the runner name with a regular expression.
Treat each new action or argument there as new root access.

The supervisor checks the pinned node ID, IP address and SSH alias before every remote call. A new machine with the same Tailscale name fails this check.

### Custom Dockerfiles

`config._resolve_dockerfile` limits which files `runr` can read and calculates the hash that names the image:

1. It resolves a relative path from the folder that holds `pools.json`.
2. It opens the file with `O_NOFOLLOW` and `O_NONBLOCK`, then needs a regular, non-empty file of 64 KiB or less.
3. It stores the first 12 hex characters of the SHA-256 as `dockerfile_hash`.

`ssh._sanitize_pool` removes the `dockerfile` path before the pool leaves the controller. The host receives the file content and the hash, but not the path.
`worker.image_tag` uses the hash in the tag `runr-custom-HASH:VERSION`, so changed content gets a new image.
The build context holds only the Dockerfile, so `COPY` from the project does not work.

### Error messages

`cli.main_entry` prints the message of a `ValueError`, `FileNotFoundError`, `FileExistsError` or `TimeoutError`.
For other expected errors, it prints only the command and error type, because a subprocess error can hold private input.
Raise `ValueError` for a problem the user can fix. Never put a secret in its message.

## Extension recipes

### Add a CLI subcommand

1. Write a `NAME_main(argv)` function in the module that owns the behavior. Use `argparse` with `prog="runr NAME"`.
2. Keep the work in a second function that takes its external calls as arguments. `github.cleanup_main` and `github.cleanup_stale` show this split.
3. Add the name to the `commands` dictionary in `cli.main`.
4. Add a line to the help text in `cli.main`. It is a literal string and does not update itself.
5. If the command changes a remote machine or deletes something, make preview the default and require `--apply`.
6. Add an offline test in [`tests/test_cli.py`](../tests/test_cli.py) or the module's test file.
7. Update [README.md](../README.md) and [CHANGELOG.md](../CHANGELOG.md).

If you add a module or asset, also add it to the required-file list in [`install.sh`](../install.sh). Package data covers only `assets/*`, `assets/images/*` and `permanent/assets/*`, so a new asset folder needs a change in [`pyproject.toml`](../pyproject.toml).

### Add a pool option

This example adds an option that limits processes, such as `pids`:

1. Add the default to `DEFAULTS` in `config.py`. `load_pool` rejects unknown keys, and `DEFAULTS` is also the list of allowed keys. An option without a default goes in the `unknown` check in `load_pool`, like `trusted_writers`.
2. Check its type and range in `worker.validate_pool`. The controller and the worker both call this function. Read it with `pool.get` and a default if old invite tickets must still work.
3. If the worker's capacity limits it, compare it with the probe result in `worker.validate`.
4. Use it in `worker.join`. Pass it as a separate item in the `docker run` list. Do not build a shell string.
5. Run `make sync-pins`, because `worker.py` changed.
6. Decide what native mode does with the option. Native mode has no container, so container limits have no effect there.
7. Update [`pools.example.json`](../pools.example.json), the SSH guide and the tests.

Permanent mode ignores pools. To change its limits, edit the Compose files in `src/runr/permanent/assets`.

### Change custom Dockerfile behavior

- Put controller file checks in `config._resolve_dockerfile`.
- Put name and hash checks in `worker.image_key` and `worker.image_tag`.
- If a new input changes the image, include it in the hash. `prepare_image` skips the build when the tag exists, so a missing input leaves an old image in use.
- If you add a controller path to the pool, remove it in `ssh._sanitize_pool`.
- Keep `test_custom_dockerfile_transferred_without_leaking_controller_path` in [`tests/test_remote.py`](../tests/test_remote.py) passing.

To add a built-in image, add its Dockerfile to `src/runr/assets/images`, then update the profile names in `worker.image_key`, `worker.validate_pool` and `worker.image_tag`. Add the file to `install.sh` and to the two hadolint steps in `ci.yml`.

### Change `worker.py` safely

1. Import only the standard library, and use only features that exist in Python 3.10.12.
2. Check every caller: `REMOTE_WORKER` in `ssh.py`, the code strings in `colab.py`, the cells in `Colab.ipynb`, `runr join`, and `permanent/install.py`. The first three find functions by name, so a rename does not cause an import error.
3. Do not pass more environment variables in `launch` or `runtime_env`. The job must not inherit the controller's or Colab's environment.
4. Run `make sync-pins` to update the notebook hash.
5. Run `make check`.
6. Commit `worker.py` and `colab/Colab.ipynb` together.

`make format` also runs the pin sync, because formatting can change the hash.

### Update a pin

1. Run the upstream check. This needs network access:

   ```sh
   python3 -B scripts/sync-pins.py --check --upstream
   ```

2. Read the upstream release notes. For a GPG key change, confirm the new key through a second official source. A changed key can mean an attack, so do not copy the new hash only to make the check pass.
3. Edit `pins.json`:
   - For `actions_runner`, change the version and both SHA-256 values.
   - For `dind_rootless_image`, keep the form `docker@sha256:DIGEST`. Use the multi-platform digest so arm64 still works.
4. Copy the values and test:

   ```sh
   make sync-pins
   make check
   ```

5. Review the diff. Only `pins.json`, the target files in the table above and the notebook hash should change.
6. Try the change on a disposable host. Offline tests do not download the new files.

If `sync-pins.py --apply` reports `Expected 1 match`, someone changed the target line's format. Fix the pattern in both `check_local` and `apply_local`. Some target files may already have new values, so review the diff before you run it again.

### Cut a release

1. Change `app_version` in `pins.json` and run `make sync-pins`.
2. Move the notes in [CHANGELOG.md](../CHANGELOG.md) under the new version.
3. Run `make check`, `make build` and the [wheel smoke test](#wheel-smoke-test).
4. Merge the change and confirm that the `ci-passed` job passed.
5. Push the tag `vX.Y.Z` on that commit. The tag starts `release.yml`.
6. Check that the release has the source archive, the wheel, the sdist and `checksums.txt`.
7. Install it with `RUNR_VERSION=vX.Y.Z` and run `runr --version`.

### Write an offline test

Start with the pattern that fits the code. The tests use `unittest`, and `tests/__init__.py` puts `src` on `sys.path`.

| Pattern | Use it for | Example |
| --- | --- | --- |
| Pass fake callables | Functions with `read`, `gh`, `run`, `queue`, `issue` or `command` arguments | `test_portable.py`, `test_remote.py` |
| Put stub programs on `PATH` | The full CLI in a subprocess | `test_cli.py`, `test_install.py` |
| Record the order of events | Safety rules about sequence | `test_portable.py`, `test_access.py` |
| Render and inspect | Generated scripts, units and Compose files | `test_permanent.py` |
| Execute the shipped string | `REMOTE_WORKER` and the notebook cells | `test_remote.py`, `test_colab_job.py` |

This test uses the first pattern. The fake `command` records each call and returns a normal `CompletedProcess`:

```python
import json
import subprocess
import unittest
from pathlib import Path
from unittest.mock import Mock

from runr import config, ssh

ROOT = Path(__file__).resolve().parents[1]


class SecretRoute(unittest.TestCase):
    def test_registration_stays_off_the_command_line(self):
        pool = config.load_pool(ROOT / "pools.example.json", "site")
        caps = {
            "arch": "x86_64",
            "cpu": 4,
            "ram_gib": 8,
            "disk_gib": 30,
            "docker": True,
            "gpu": False,
        }
        calls = []

        def command(args, **kwargs):
            calls.append((args, kwargs["input"]))
            return subprocess.CompletedProcess(args, 0, json.dumps(caps))

        issue = Mock(return_value="private-ticket")
        ssh.run(pool, "build", lambda p: 42, issue, command)

        for args, _ in calls:
            self.assertNotIn("private-ticket", str(args))
        self.assertIn("private-ticket", calls[-1][1])
```

Follow these rules:

- Test the public function that callers use. `ssh.run` is better than a private helper.
- Check the failure path as well as the success path. For a registration change, assert that the runner is deleted.
- Use example names such as `alex/widget` and `build-01`. Do not use real hosts, addresses or tokens.
- Do not add a network call, even a short one. Use a fake or `127.0.0.1`.
- Use a temporary `HOME` when the code writes user files.

## Local development and verification

### Requirements

- Python 3.12 or later, Bash and `openssl` for the tests
- Docker with Compose, for the Compose checks
- [uv](https://docs.astral.sh/uv/) for lint tools and builds

You do not need a virtual environment to run `runr` from a checkout:

```sh
./runr --help
./runr doctor
./colab/colab-runner --help
```

### Make targets

| Command | What it does |
| --- | --- |
| `make test` | Runs all `unittest` tests with `PYTHONPATH=src` |
| `make check-pins` | Checks pinned values and the notebook hash |
| `make sync-pins` | Copies `pins.json` values and updates the notebook hash |
| `make lint` | Runs Ruff, `bash -n`, ShellCheck and `docker compose config` |
| `make format` | Formats Python code, then syncs pins |
| `make check` | Runs `check-pins`, `lint` and `test` |
| `make build` | Deletes `dist`, then builds the wheel and sdist |
| `make clean` | Deletes build output and the Ruff cache |

`make lint` uses `uvx`, which can download Ruff and ShellCheck on the first run. Only the tests are guaranteed to work offline.
CI also runs hadolint on both Dockerfiles, a gitleaks scan and the wheel smoke test. `make check` does not include these.

### Run one test

```sh
PYTHONPATH=src python3 -B -m unittest -v tests.test_remote
PYTHONPATH=src python3 -B -m unittest -v tests.test_remote.Remote.test_ssh_handoff
```

### Suggested order of work

1. Run the one test file that covers your change.
2. If you changed `worker.py` or `pins.json`, run `make sync-pins`.
3. Run `make check` before you open a pull request.
4. If you changed packaging, assets or entry points, run the wheel smoke test.
5. If you changed a remote script, firewall rule or systemd unit, try it on a disposable host. The offline tests check text, syntax and order. They do not boot a machine.

### Wheel smoke test

A checkout reads assets from `src`, so it does not show that the wheel lacks a file. This test installs the wheel in a clean environment, as CI does:

```sh
make build
uv venv /tmp/runr-smoke
uv pip install --python /tmp/runr-smoke/bin/python dist/runr-*.whl

cd /tmp
/tmp/runr-smoke/bin/runr --version
/tmp/runr-smoke/bin/runr workflow alex/widget
/tmp/runr-smoke/bin/runr setup build-host --pool alex/widget
/tmp/runr-smoke/bin/runr permanent --host build-01 --repo alex/widget --output /tmp/runr-perm-smoke
/tmp/runr-smoke/bin/runr-colab alex/widget --workflow
```

These commands only print or render files. They do not contact a host.
Use new folder names if `/tmp/runr-smoke` or `/tmp/runr-perm-smoke` already exists.

### Before you open a pull request

- `make check` passes.
- `worker.py` and the notebook hash agree.
- New modules and assets are in `install.sh` and in the wheel.
- No secret appears in an argument, log or error message.
- Every failure after registration deletes the runner, or the code explains why it cannot.
- The guides match the new behavior.
