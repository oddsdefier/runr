# Troubleshooting

Run `runr doctor` on the controller first to verify `python3`, `gh`, `ssh`, `tailscale`, `openssl`, and `colab` are on `PATH`.

## No matching queued job

`runr remote` and `runr-colab` print the exact repository and `runs-on` line they look for.

- Make sure the workflow is on the default branch and was triggered by the repo owner (or a listed `--trusted-writer`).
- Check queued jobs and current runners with `runr status OWNER/REPO`.
- Job labels must match the printed set exactly; extra or missing labels will not match.

## Private repository or collaborator check failed

By default, `runr` requires a private personal repo with zero forks and the owner as the only collaborator.
For teams or organizations, disable forking in GitHub settings, pass `--trusted-writer LOGIN` (or set `trusted_writers` in `pools.json`), and confirm `gh auth status` has repo admin access.

## Container DNS fails behind `ci_guard`

`guard.nft` blocks container traffic to private IPs, CGNAT/Tailscale (`100.64.0.0/10`), and link-local addresses (`169.254.0.0/16`).
If your host already had `/etc/docker/daemon.json` without public resolvers and `/etc/resolv.conf` points to a private VPC resolver or Tailscale MagicDNS (`100.100.100.100`), add `"dns": ["1.1.1.1", "8.8.8.8"]` to `/etc/docker/daemon.json` and restart Docker.

## `ci_guard` disappears after reboot

Check `sudo nft list table inet ci_guard` and `systemctl status ci-guard.service`.
Make sure `ci-guard.service` has `After=local-fs.target nftables.service`, otherwise Debian/Ubuntu's default `/etc/nftables.conf` flushes all tables after `ci-guard` loads.

## SSH host setup rejected

- `runr setup` refuses machines that already have containers or `/opt/ci-worker`. Start with a clean VM.
- Save the host's SSH key in `~/.ssh/known_hosts` first (`StrictHostKeyChecking=yes` refuses unknown keys).
- For non-root logins, confirm `ssh HOST sudo -n true` succeeds.

## Permanent worker shows `offline` or `missing`

On the controller:

```sh
systemctl --user status 'ci-HOST-worker@*'
journalctl --user -u 'ci-HOST-worker@general.service' -n 50 --no-pager
python3 -IB "$HOME/.local/share/runr/HOST/controller/runner-health.py"
```

On the worker:

```sh
sudo /usr/local/sbin/ci-control general status
sudo /usr/local/sbin/ci-control db verify
sudo journalctl -u ci-images.service -n 50 --no-pager
```

## Google Colab runtime stuck or failed

Check active runtimes with the same auth flag you used to launch:

```sh
colab --auth=adc usage
colab --auth=adc stop -s SESSION
```

Drop `--auth=adc` for keyring OAuth. Clean up leftover GitHub registrations with `runr cleanup OWNER/REPO --apply`.
