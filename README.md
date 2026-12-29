# runr

Run GitHub Actions jobs on your own Linux machines or temporary Google Colab VMs.
Each runner takes one job, then throws away its container or VM so state does not pile up between runs.

| Mode | Guide | Isolation | Docker in jobs | Tailscale | Cold start |
| --- | --- | --- | --- | --- | --- |
| Temporary SSH host | [SSH guide](docs/ssh.md) | Docker + `ci_guard` | No | Optional | ~10-20s warm |
| Always-on VPS | [Permanent guide](docs/permanent.md) | Docker + rootless DinD | Yes (`db` role) | Required | ~5-15s |
| Private worker invite | [Invite guide](docs/invite.md) | Docker or native | No | Required | ~10-20s warm |
| Google Colab | [Colab guide](colab/README.md) | Native VM | No | Not used | ~1-2 min |

For Boat, SSH and GitHub-hosted jobs, see the [fleet guide](docs/fleet.md). Fleet commands currently require this checkout.

Use private repositories whose workflows and dependencies you trust.
Read [SECURITY.md](SECURITY.md) before connecting a machine.
For maintenance and internals, see [architecture](docs/architecture.md), [developer guide](docs/developer-guide.md), [upgrading](docs/upgrading.md), and [troubleshooting](docs/troubleshooting.md).

## Install

Run this on your Linux controller (needs Bash 4+, `curl`, GNU `tar`, and Python 3.12+).

```sh
curl -fsSL https://raw.githubusercontent.com/oddsdefier/runr/main/install.sh | bash
```

Read [install.sh](install.sh) first if you prefer. It fetches the latest release tag, checks its SHA-256 against `checksums.txt`, and installs `runr` and `runr-colab` into `~/.local/bin`.
Set `RUNR_VERSION=v0.1.0` to pin a version. Re-running upgrades cleanly and removes older copies.
If your shell does not find the commands, add `export PATH="$HOME/.local/bin:$PATH"`.

You can also install `runr` as a standard zero-dependency Python package with `uv` or `pipx`:

```sh
uv tool install git+https://github.com/oddsdefier/runr.git@v0.1.0
```

To install and [prepare a fresh SSH host](docs/ssh.md#before-you-start) in one command:

```sh
curl -fsSL https://raw.githubusercontent.com/oddsdefier/runr/main/install.sh | bash -s -- setup build-host --apply
```

Omit `--apply` to preview the remote changes first.
Use `runr doctor` to check local tools, `runr status OWNER/REPO` to inspect runners, `runr cleanup OWNER/REPO` to remove offline registrations, and `runr uninstall` to remove a `curl` install.

## Set up the controller

The controller holds your GitHub login and mints one-job registrations. Install the [GitHub CLI](https://cli.github.com/) there and sign in:

```sh
gh auth login --hostname github.com
```

By default, `runr` expects a private personal repository with zero forks and no other collaborators.
For teams or organizations, disable forking on the repo and pass `--trusted-writer LOGIN` (or list `trusted_writers` in `pools.json`).

## Queue a test job

Print a starter workflow offline, then save it as `.github/workflows/runr-check.yml` on your target repo's default branch.

```sh
runr workflow alex/widget
```

For Colab, run `runr-colab alex/widget --workflow` instead.
If you already have a workflow, copy just the `runs-on` line into your job, then trigger **Check runr** from GitHub Actions.

## Run your first SSH job

Point `runr` at a [dedicated Linux VM](docs/ssh.md#before-you-start) with a verified SSH host key and root or passwordless sudo:

```sh
runr remote alex/widget build-host --setup
```

If no matching job is queued, `runr` exits without touching the host.
When a job is waiting, it installs Docker and firewall rules, builds the image, registers one runner, and runs the job. Drop `--setup` on later runs, or [prep the host ahead of time](docs/ssh.md#prepare-the-host-before-you-queue-a-job).

## Customize a temporary worker

Passing `alex/widget` uses the `widget` label, `x64` architecture, the [general image](src/runr/assets/images/general.Dockerfile), 2 CPUs, 4 GiB RAM, and 6 GiB free disk.

To override any of those (or pick `arm64`, the [browser image](src/runr/assets/images/browser.Dockerfile), a custom `dockerfile`, or `trusted_writers`), put named pools in `~/.config/runr/pools.json` (or point `RUNR_CONFIG` at another path):

```json
{
  "web": {"repo": "alex/widget", "image": "browser"},
  "rust": {"repo": "alex/widget", "dockerfile": "./rust.Dockerfile", "cpu": 4, "ram_gib": 8},
  "arm": {"repo": "my-org/widget", "arch": "arm64", "trusted_writers": ["alice", "bob"]}
}
```

Then pass the pool name instead of `owner/repo`:

```sh
runr workflow web
runr remote web build-host
```

Custom Dockerfiles receive `ARG RUNNER_VERSION` and get content-hashed tags (`runr-custom-<hash>:<version>`), so editing the file triggers a rebuild automatically.
See [pools.example.json](pools.example.json) for all fields. Pool names allow up to 32 lowercase letters, digits, dots, underscores, or hyphens, and cannot start with `colab-` or match platform labels like `linux`.

## Check changes locally

Run the full offline suite (Python 3.12+, Bash, OpenSSL, and Docker Compose v2):

```sh
make check
```

[Runner Up](https://github.com/kunchenguid/runner-up) inspired the controller/worker split.
