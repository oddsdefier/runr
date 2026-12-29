# Run a CI fleet

Use one Linux controller for a few dedicated workers. Run the examples from this checkout. Release v0.1.0 predates fleet commands.

## Choose where GitHub sends the job

| Workflow setting | Who starts and stops workers | What runr does |
| --- | --- | --- |
| `runs-on: ubuntu-latest` | GitHub | Shows queued and running jobs |
| `runs-on: boat` | Boat's native CI integration | Shows queued and running jobs |
| `runs-on: [self-hosted, linux, x64, single-job, widget]` | Your controller | Wakes a Boat sandbox or SSH host for a matching job |

Native Boat CI requires its own repository integration. A Boat sandbox ID only matters for the third row.

```sh
./runr fleet workflow alex/widget --mode orchestrated
./runr fleet workflow alex/widget --mode hybrid
```

Copy the first command's output into a trusted job. The second prints a switch for pushes to main.
Set the repository variable `CI_RUNS_ON` to one of the JSON arrays in that example. Other events use GitHub-hosted runners.

GitHub [matches runner labels](https://docs.github.com/en/actions/how-tos/manage-runners/self-hosted-runners/use-in-a-workflow) when assigning jobs.
Changing the workflow affects future runs. A queued job cannot switch providers by changing its labels mid-run.

**Multi-job and database workflows.** General jobs use `[self-hosted, linux, x64, single-job, widget]`.
Use `./runr fleet drain alex/widget --watch --apply` to catch later jobs after dependencies finish.
Keep database jobs (`widget-db`) on a [permanent DB worker](permanent.md). Fleet containers lack the isolated Docker engine those jobs require.

## Prepare workers once

Use a [trusted private repository](../SECURITY.md) and a dedicated machine without personal files or secrets.
Install Python 3.12+, OpenSSH, and GitHub CLI on the controller. Sign in with `gh auth login`.
Use [verified host keys and passwordless sudo](ssh.md#before-you-start) for SSH hosts.

For Boat, install its CLI and run `boat login`. Use an existing dedicated sandbox without inherited credentials.
To create one explicitly, run `boat new --no-env --ttl 3600`. This starts paid compute.
Save its ID and run `boat stop YOUR_ID --yes` before setup. Substitute that ID below.

```sh
./runr fleet init --repo alex/widget --boat-id bx_example123 --ssh build-host --apply
./runr fleet doctor
./runr fleet setup --pool alex/widget
./runr fleet setup --pool alex/widget --apply
```

Omit either worker flag to use just one provider. Omit both for native queue monitoring only.
Init writes `~/.config/runr/fleet.json` once. Edit that file to add workers. Set `RUNR_FLEET_CONFIG` to choose another path.
Setup installs Docker and firewall rules, builds matching images, then stops machines it woke.
Setup leaves already running machines on. Run setup again after changing images or replacing a machine.

## Daily commands

```sh
./runr fleet status --pool alex/widget --json
./runr fleet health --pool alex/widget --json
./runr fleet drain alex/widget --dry-run
./runr fleet drain alex/widget --watch --apply --max-minutes 60 --max-jobs 10 --max-usd 0.50
./runr fleet metrics --since 24 --json
./runr fleet deploy --pool alex/widget
./runr fleet backup ~/.local/state/runr/fleet-backup.db --apply
```

For production operation on a dedicated Linux controller, `./runr fleet deploy --pool alex/widget --apply --enable` installs `runr-fleet.service`, `runr-reconcile.timer`, and `runr-health.timer`.
Reconciliation uses its own lock (`fleet-reconcile`), so `runr-reconcile.timer` cleans up crashed leases and stray containers (`--inventory`) without colliding with a running `drain --watch --apply`.
To cut pickup latency without polling faster, pass `--webhook-bind 127.0.0.1:8787` with `RUNR_WEBHOOK_SECRET_FILE` (chmod 600) behind TLS; valid HMAC-SHA256 `workflow_job` `queued` events wake watch mode immediately while periodic polling remains as reconciliation.
Configure optional `github_app` (`app_id`, `installation_id`, `private_key_path`) in `fleet.json` to mint short-lived installation tokens instead of long-lived CLI credentials.
For GitHub App dispatch, configure trusted writers. The owner-only check requires a personal GitHub login.
See [fleet-runbooks.md](fleet-runbooks.md) for controller replacement, credential rotation, outages, rollback, and emergency shutdown procedures.

Drain, backup and unpause preview changes by default. Pass `--apply` to make changes.
Add `--apply` to existing drain services before restarting them. New service files include it.
A drain preview reads GitHub and plans the first batch. An applied drain exits when the queue empties.
Use `--watch` for workflows with dependent jobs. Pass several pools together to share capacity.
Use `--member boat-primary` to select a worker. Restrict team repositories with [trusted writers](../README.md#set-up-the-controller).

Ctrl-C, SIGTERM and the time limit stop new assignments. Running workers finish under their own timeouts.
The job limit counts attempts, including failed starts. Check GitHub for test results.
A completed worker means its runner process exited cleanly. GitHub can still report failing tests.
Metrics include a GitHub conclusion only when the job identifies the same runner and reports a result.

## Stop and recover

```sh
./runr fleet stop --all --pause --apply
./runr fleet status --json
./runr fleet reconcile
./runr fleet reconcile --apply
./runr fleet unpause --apply
```

Emergency stop separates container cancellation, provider shutdown, and GitHub registration cleanup.
If SSH or GitHub fails during an outage, provider shutdown still runs for identity-verified members, and unresolved leases stay recorded for `reconcile`.
SSH machines without a stop command stay on. Native jobs continue. Cancel those through GitHub.
Boat normally saves a snapshot. Use `--force` only if losing changes since the last snapshot is acceptable.
Check provider state after any stop error. Wait for the old drain to exit before reconciling or unpausing.

| Symptom | What to do |
| --- | --- |
| Empty queue | Check the repo, complete label set, actor, triggering actor and upstream jobs. |
| No eligible worker | Check capabilities, minimum queue depth, budgets, cooldowns and open leases. |
| SSH drops or a worker dies | Check GitHub before rerunning anything. Reconnect the host and reconcile. |
| Runner hangs | Check the pickup and job deadlines. Inspect the named container and GitHub runner ID in status. |
| Controller crashes | Restart on the same machine. A drain checks stale leases and unfinished starts before scheduling. |
| Busy runner or GitHub outage | Leave the lease intact. Restore access and reconcile after GitHub reports the runner idle or absent. |
| Stopped Boat with an outstanding lease | Inspect the sandbox. Resume it manually for cleanup, reconcile, then verify shutdown. |
| Missing registration record | Preview `reconcile --pool alex/widget`. Adding `--apply` sweeps offline `runr-` registrations across that repository. |
| Boat quota or API limit | Check `boat limits`. Other providers can continue. Retry after the limit resets. |
| Credential change | Refresh `gh auth login` or `boat login`. Update both SSH key paths, verify access, then revoke old credentials. |

## How the controller works

```text
GitHub Actions
  ├── native labels ─── provider queue ────── fleet status
  └── trusted self-hosted queue
       └── drain lock → check leases → choose workers
            ├── Boat → resume → refresh SSH and pin host key
            └── SSH  → check reachability or run start_cmd
                        ↓
            probe Docker → recheck queue → register one runner
                        ↓
            record lease → run container → release → stop if owned
```

The [coordinator](../src/runr/fleet/scheduler.py) rotates pools and dispatches independent workers concurrently.
GitHub assigns the actual job. A queue ID signals demand and cannot reserve a job.
Keep untrusted code off every workflow that can target those labels.

The [provider interface](../src/runr/fleet/provider.py) separates native queue reads from worker operations.
Managed providers implement `start`, `refresh_access`, `health`, `stop`, and optional lifetime checks. They share Docker provisioning, firewall verification, execution, and cancellation.
[Boat](../src/runr/fleet/providers/boat.py) checks quotas, resumes with a lifetime limit, rotates warm sandboxes before remaining TTL drops below the job requirement, and refreshes the [SSH endpoint and host key](https://docs.boat.dev/api/reference/agent/configure-sandbox-ssh-key).
[SSH](../src/runr/fleet/providers/ssh.py) supports optional local `status_cmd`, `start_cmd`, and `stop_cmd` argument arrays for other VM providers, plus an optional `work_dir` host path (for example `/mnt/ci-work`) to bind-mount per-job `_work`, `.cache`, and `/tmp` folders and delete them after each job.
SSH authentication or host-key errors stop immediately without invoking `start_cmd`. `status_cmd` may print `running`/`stopped` or JSON (`{"state":"running"}`), and `start_cmd` may emit `{"state":"running","changed":false}` to report an already-running host without transferring ownership. Keep this configuration under your control.

The controller records start intent before requesting power and registration intent (with a unique `runner_name`) before calling GitHub.
If persisting a returned `runner_id` fails, it attempts immediate deletion on GitHub; incomplete registrations recover by `runner_name` during `reconcile`.
Before registration, health checks verify active `ci_guard` firewall rules (`require_firewall: true` by default). Each container also receives a worker-side execution deadline so hung jobs self-terminate even if SSH drops.
The firewall check requires the full [bridge rules](../src/runr/assets/guard.nft), including loopback, mapped IPv6 and Tailscale blocks.
The check rejects rules it cannot verify. Review custom rules before upgrading workers.
Watch mode classifies GitHub auth, rate-limit, server, and transport failures separately: auth and 404 errors drop only that pool, while rate limits and temporary failures keep the pool scheduled with individual backoff deadlines.
Multiple pools in the same repository share one GitHub queue snapshot per poll, and idle watch drains back off from `poll_interval_seconds` (20s) up to `max_poll_interval_seconds` (60s).
After cleanup, another worker can take a job that remains queued.
An open lease blocks reassignment until cleanup succeeds. Watch mode checks leases on every poll.
The scheduler skips failed workers for the remaining drain. Three consecutive failures open a five-minute cooldown across drains.
A provider rate limit delays new starts there. A fresh drain checks GitHub again before registering workers.

State lives in SQLite WAL (`fleet.db`) under `~/.local/state/runr/fleet` unless you set `RUNR_FLEET_STATE_DIR`, with `state.json` and rotating `events.jsonl` mirrors for quick inspection.
Keep this directory private (`0700`). SQLite records leader leases, monotonic fencing tokens, controller heartbeats, explicit worker states, persisted provider cooldowns, indexed event metrics (separating worker exit status from GitHub job conclusions), and provider balance snapshots for cost-drift reconciliation.
For multiple controllers, install the PostgreSQL client library (`libpq.so.5`) on each Linux controller.
Set `RUNR_FLEET_DSN` privately and add this field to `fleet.json`.

```json
{"storage": {"backend": "postgres", "dsn_env": "RUNR_FLEET_DSN", "leader_ttl_seconds": 60}}
```

Use a direct database connection or session pooling. Setup and reconciliation use session locks.
PostgreSQL serializes state changes and uses its clock to reject expired leadership tokens.
Both backends write SQLite backups. See the [restore procedure](fleet-runbooks.md#1-controller-replacement-and-backup-restore).

Cached Docker images embed `runr.recipe_sha256` and rebuild automatically when a Dockerfile changes.
Multiple repositories poll concurrently per cycle, and shutdowns run in bounded parallel batches so one slow host does not stall the fleet.

## Capacity and rollout

- Start with one worker per machine. The template allows four simultaneous SSH jobs and two Boat jobs across distinct machines.
- Warm workers win first. Lower priority numbers win next. Set `scale_min_queue` to delay extra workers until enough jobs wait.
- The template polls every 20 seconds when active and backs off up to 60 seconds when idle. Pools in the same repository share one queue snapshot per poll.
- Pickup defaults to 120 seconds. Boat defaults to a 30-minute `max_job_seconds` inside a 60-minute TTL so warm sandboxes can run multiple jobs and rotate safely before expiration.
- Set `hourly_usd` to your own rates. The template assumes zero marginal SSH cost and $0.036 per Boat hour.
- Admission reserves a full job timeout per active slot. Defaults allow $1 per drain, $5 per UTC day and $3 daily for Boat.
- Estimates exclude native jobs, setup, start fees, crash gaps and time after the controller releases a machine.
- Use provider spending limits and automatic shutdown. `--keep-warm` leaves machines running under your control.

First, test one trusted job with `--max-jobs 1`. Verify the runner disappears and the provider confirms shutdown.
Next, interrupt a test drain and confirm recovery. Then add a second worker and compare queue depth, startup time and cost.
Scale only after checking provider quotas. Keep a single controller until you have shared locking and durable ownership records.
