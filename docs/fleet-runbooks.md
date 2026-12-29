# Fleet operational runbooks

Use these procedures for production incidents on a single-controller `runr fleet` deployment.

## 1. Controller replacement and backup restore

Take regular consistent SQLite backups from the active controller:

```sh
./runr fleet backup ~/.local/state/runr/fleet-backup-$(date -u +%Y%m%dT%H%M%SZ).db --apply
```

PostgreSQL exports all fleet tables to the same SQLite format.
Stop all controllers before restoring. Choose SQLite storage and use a fresh state directory without old JSON mirrors.
Use native PostgreSQL backups to restore a shared PostgreSQL database.

To move to a replacement Linux controller:

1. Stop scheduling on the old controller (if reachable):
   ```sh
   systemctl --user stop runr-fleet.service runr-reconcile.timer runr-health.timer
   ./runr fleet backup /tmp/fleet.db --apply
   ```
2. Copy `~/.config/runr/fleet.json`, `~/.config/runr/pools.json`, and `/tmp/fleet.db` (mode `0600`) to the new host. Do not copy raw credentials into git.
3. Place `fleet.db` at `~/.local/state/runr/fleet/fleet.db` (`chmod 600`), install `gh`, `ssh`, `boat`, and `openssl`, and authenticate.
4. Preview recovery, including stray containers on running hosts:
   ```sh
   ./runr fleet doctor
   ./runr fleet reconcile --inventory --pool alex/widget
   ./runr fleet reconcile --inventory --pool alex/widget --apply
   ```
5. Re-install and enable the controller units:
   ```sh
   ./runr fleet deploy --pool alex/widget --apply --enable
   ./runr fleet health --pool alex/widget --json
   ```

If the old controller disk was completely lost without a backup, start with a fresh state directory and run `./runr fleet reconcile --inventory --pool alex/widget --apply` while no jobs are running. Check `boat list` and `gh api repos/OWNER/REPO/actions/runners` before enabling the service.

### Multi-controller PostgreSQL HA failover

When using `"storage": {"backend": "postgres", "dsn_env": "RUNR_FLEET_DSN", "leader_ttl_seconds": 60}`:

- Only the controller holding the active `fleet-drain` leader lease dispatches jobs; standby controllers exit or wait until the lease expires.
- After `leader_ttl_seconds`, a standby controller acquires leadership with a strictly higher `fence_token`.
- Any fenced write (`upsert_lease`, `record_vm_started`, `renew_leader`) from a partitioned stale controller fails immediately with `StaleLeaderError`, aborting that controller before duplicate ownership can occur.

## 2. Credential rotation

### GitHub App private key (recommended)

1. Generate a second private key in your GitHub App settings and save it on the controller with `chmod 600`.
2. Update `github_app.private_key_path` in `~/.config/runr/fleet.json`.
3. Verify token minting and API access with `./runr fleet status --pool alex/widget`.
4. Restart `runr-fleet.service` (`systemctl --user restart runr-fleet.service`) and revoke the old key in GitHub.

### Boat API key or CLI login

1. Rotate the Boat API key or run `boat login`.
2. Confirm `./runr fleet status --json` reads `quotas.boat` without auth errors.
3. Revoke the previous Boat key.

### SSH worker keys

1. Add the new public key to each SSH host's `authorized_keys` (for Boat, Boat injects the configured `ssh_pubkey_path` automatically on refresh).
2. Update `ssh_pubkey_path` / `ssh_identity_path` in `fleet.json` and verify `ssh TARGET true`.
3. `runr` stops immediately on SSH auth errors without calling `start_cmd` or stopping the VM. After confirming access, remove the old key from the worker.

### Webhook secret

1. Write the new secret to an owner-only file (`chmod 600`) referenced by `RUNR_WEBHOOK_SECRET_FILE`.
2. Update the webhook secret in GitHub repository settings and restart `runr-fleet.service`.

## 3. Provider outages

### GitHub outage or rate limit

- Watch mode keeps temporarily failing pools scheduled with per-pool retry deadlines (`Retry-After` for HTTP 429, exponential backoff up to 300s for 5xx/network errors).
- Check remaining API allowance with `./runr fleet health --pool alex/widget --json`.
- Do not delete local leases manually during a GitHub outage; leave them intact so `runr-reconcile.timer` cleans up once GitHub recovers.

### Boat quota exhaustion or outage

- Boat rate limits persist a provider cooldown in SQLite so retries do not hammer Boat across restarts, while SSH members keep draining.
- Check `boat limits` and `boat list`.
- If a Boat balance drop exceeds estimated spend (`cost_drift` alert in `runr fleet health`), inspect `boat list` for running sandboxes started outside `runr` or failed stops.

### SSH host unreachable or degraded

- Three consecutive worker failures open a 5-minute circuit breaker on that member.
- Verify host reachability, disk space, Docker health, and active `ci_guard` firewall rules (`sudo nft list table inet ci_guard`).
- Re-run `./runr fleet setup MEMBER --pool alex/widget --apply` if `ci_guard` rules were cleared after a reboot.

## 4. Failed upgrades and rollback

1. Check unit logs: `journalctl --user -u runr-fleet.service -u runr-reconcile.service -n 100`.
2. Verify cached container images match current Dockerfiles (images carry `LABEL runr.recipe_sha256` and rebuild automatically when stale):
   ```sh
   ./runr fleet setup --pool alex/widget --apply
   ```
3. To roll back code:
   ```sh
   systemctl --user stop runr-fleet.service
   ./runr fleet backup /tmp/pre-rollback.db --apply
   git checkout <previous-known-good-tag>
   ./runr fleet doctor
   systemctl --user start runr-fleet.service
   ```

## 5. Emergency shutdown and post-incident recovery

1. Stop all managed workers in parallel and pause future drains:
   ```sh
   ./runr fleet stop --all --pause --reason "incident description" --apply
   ```
   Container cancellation, provider shutdown, and GitHub cleanup run as separate stages per member. Even if SSH or GitHub fails, provider shutdown still runs for identity-verified members.
2. Check every error in the output and confirm provider billing stopped (`boat list`, VM console).
3. Inspect remaining leases and alerts:
   ```sh
   ./runr fleet status --pool alex/widget --json
   ./runr fleet health --pool alex/widget --json
   ```
4. Once external connectivity and workers are healthy, reconcile remaining leases and stray containers:
   ```sh
   ./runr fleet reconcile --inventory --pool alex/widget
   ./runr fleet reconcile --inventory --pool alex/widget --apply
   ```
5. Clear the pause latch only after `reconcile` reports zero errors:
   ```sh
   ./runr fleet unpause --apply
   ```
