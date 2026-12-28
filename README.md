# runr

Run a GitHub Actions job on your own Linux machine or a temporary Google Colab machine.
Each runner accepts one job. You decide whether to keep the machine.

| Setup | Guide | Isolation | Docker / DB | Tailscale | Cold start |
| --- | --- | --- | --- | --- | --- |
| Temporary SSH host | [Run one Docker job](docs/ssh.md) | Docker + `ci_guard` | Container job | Optional | ~10-20s warm |
| Always-on VPS | [Keep runners ready](docs/permanent.md) | Docker + rootless DinD | Yes (`db` role) | Required | ~5-15s |
| Private worker invite | [Invite a worker](docs/invite.md) | Docker or native | Docker mode | Required | ~10-20s warm |
| Google Colab runtime | [Run one Colab job](colab/README.md) | Native ephemeral VM | No | Not used | ~1-2 min |

Use a private repository whose workflows and dependencies you trust.
Read [what a job can access](SECURITY.md) before connecting a worker.
See [architecture](docs/architecture.md), [upgrading](docs/upgrading.md), and [troubleshooting](docs/troubleshooting.md) for day-2 operations.
To change or maintain `runr`, read the [developer guide](docs/developer-guide.md).

## Install

Run this on the Linux machine that controls your workers. Use Bash 4+, curl, GNU tar and Python 3.12 or later.

```sh
curl -fsSL https://raw.githubusercontent.com/oddsdefier/runr/main/install.sh | bash
```

Review [install.sh](install.sh) before running it. The installer resolves the latest release tag, verifies the archive SHA-256 against `checksums.txt`, and installs `runr` and `runr-colab` in `~/.local/bin`.
Set `RUNR_VERSION=v0.1.0` to pin a release. Run the command again to upgrade; old versions are pruned automatically.
If your shell cannot find the commands, run `export PATH="$HOME/.local/bin:$PATH"`.

Or install as a standard zero-dependency Python package with `uv` or `pipx`:

```sh
uv tool install git+https://github.com/oddsdefier/runr.git@v0.1.0
```

To install and [prepare a dedicated SSH host](docs/ssh.md#before-you-start) in one command, replace `build-host` with your verified SSH target.

```sh
curl -fsSL https://raw.githubusercontent.com/oddsdefier/runr/main/install.sh | bash -s -- setup build-host --apply
```

This changes the remote firewall and can restart Docker. Omit `--apply` to preview the remote changes.
Run `runr doctor` to check local prerequisites, `runr status OWNER/REPO` to inspect runners, `runr cleanup OWNER/REPO` to remove offline registrations, or `runr uninstall` to remove curl-installed binaries.

## Try it offline

Replace `alex/widget` with your repository and `build-host` with your SSH target.

```sh
runr workflow alex/widget
runr setup build-host --pool alex/widget
```

The first command prints a test workflow. The second previews host changes and the Docker image.
Neither command writes files or contacts a server.

## Set up the controller

The controller runs `runr` and holds your GitHub credentials. Install the [GitHub CLI](https://cli.github.com/) there.
By default, sign in as the personal owner of a private repository without forks or other collaborators.
For teams or organization repositories with forking disabled, pass `--trusted-writer LOGIN` (or set `trusted_writers` in `pools.json`).

```sh
gh auth login --hostname github.com
```

Skip sign-in if `gh auth status` already shows the expected login.

## Queue a test job

Save the output of `runr workflow alex/widget` as `.github/workflows/runr-check.yml` in the **target repository**.
For Colab, use `runr-colab alex/widget --workflow` instead.
If you already have a workflow, copy just the printed `runs-on` line into the job.

Put the workflow on the default branch. In GitHub Actions, select **Check runr** and choose **Run workflow**.
Start temporary workers after you queue the job. Permanent workers pick it up automatically.

## Set up an SSH host and run one job

Use a [fresh, dedicated host](docs/ssh.md#before-you-start) with a verified SSH key and root or passwordless sudo.
The installer can restart Docker and changes the host firewall.

```sh
runr remote alex/widget build-host --setup
```

An empty queue skips setup. Omit `--setup` for later jobs.
You can also [prepare the host before you queue a job](docs/ssh.md#prepare-the-host-before-you-queue-a-job).

Temporary workers check the repository, the actor who started or reran the workflow, and the exact job labels.
GitHub assigns the job. Another worker can claim it first.
Check the runner name and the job result in GitHub Actions.

## Customize a temporary worker

Passing `alex/widget` selects the `widget` label, `x64` architecture, and the [general image](src/runr/assets/images/general.Dockerfile).
The worker needs two CPUs, 4 GiB of available memory and 6 GiB free on the Docker disk (or `/tmp` in native mode).
The default job uses no GPU.

Use a named pool for a different label, image, custom `dockerfile`, architecture (`x64` or `arm64`), resource limit, or `trusted_writers` list.
Create `~/.config/runr/pools.json` or point `RUNR_CONFIG` at another file.
A source checkout also accepts `pools.json` beside `runr`.
Each entry needs a repository. Omit any settings that match the defaults.

```json
{
  "web": {"repo": "alex/widget", "image": "browser"},
  "rust": {"repo": "alex/widget", "dockerfile": "./rust.Dockerfile", "cpu": 4, "ram_gib": 8},
  "arm": {"repo": "my-org/widget", "arch": "arm64", "trusted_writers": ["alice", "bob"]}
}
```

Use the pool name in both commands. Passing the full repository name always selects the defaults.

```sh
runr workflow web
runr remote web build-host
```

The [browser image](src/runr/assets/images/browser.Dockerfile) includes browser libraries and fonts.
Custom Dockerfiles receive `ARG RUNNER_VERSION` and are tagged by content hash (`runr-custom-<hash>:<version>`), so edits rebuild automatically.
See [pools.example.json](pools.example.json) for all settings.
Docker limits CPU, memory, swap and PIDs. Native jobs use the machine's installed software.

Pool labels accept up to 32 lowercase letters, numbers, dots, underscores or hyphens.
Start with a letter or number. Reserve `colab-` for Colab and avoid platform labels like `linux`.
Use a short pool name if your repository name conflicts with these rules.

## Check a change offline

Run the full check suite from the source directory with Python 3.12, Docker Compose v2, Bash and OpenSSL.

```sh
make check
```

Or run the unit tests directly:

```sh
PYTHONPATH=src python3 -B -m unittest -v
```

[Runner Up](https://github.com/kunchenguid/runner-up) inspired the split between the controller and workers.
