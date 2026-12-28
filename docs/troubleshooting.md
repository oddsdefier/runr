# Troubleshooting

Start with `runr doctor` on the controller to confirm `python3`, `gh`, `ssh`, `tailscale`, `openssl`, and `colab` are on `PATH`.

## No matching queued job

`runr remote` and `runr-colab` print the exact repository and `runs-on` selector they expect.

- Verify the workflow file is on the default branch and triggered by the repository owner (or a listed `--trusted-writer`).
- Check queued jobs and current runners with `runr status OWNER/REPO`.
- Remember GitHub labels must match the exact set printed by `runr workflow`.

## Private repository or collaborator check failed

By default, `runr` requires a private personal repository with zero forks and the owner as sole collaborator.

- For organization or team repositories, disable forking in repository settings and pass `--trusted-writer LOGIN` (or set `"trusted_writers"` in `pools.json`).
- Verify your `gh` account has repository admin permission (`gh auth status`).

## Container DNS fails behind `ci_guard`

`guard.nft` drops container egress to RFC1918 (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), CGNAT/Tailscale (`100.64.0.0/10`), and link-local (`169.254.0.0/16`).
If your host already had an `/etc/docker/daemon.json` without public DNS servers and `/etc/resolv.conf` points to a private resolver or Tailscale MagicDNS (`100.100.100.100`), add `"dns": ["1.1.1.1", "8.8.8.8"]` to `/etc/docker/daemon.json` and restart Docker.

## `ci_guard` missing after reboot

Check `sudo nft list table inet ci_guard` and `systemctl status ci-guard.service`.
Ensure `ci-guard.service` includes `After=local-fs.target nftables.service` so default `/etc/nftables.conf` does not flush rules after `ci-guard` loads.

## SSH host setup rejected

- `runr setup` refuses hosts that already have running/stopped containers or `/opt/ci-worker`. Use a clean dedicated VM.
- Ensure the SSH host key is already in `~/.ssh/known_hosts` (`StrictHostKeyChecking=yes` rejects unknown keys).
- For non-root logins, confirm passwordless sudo works (`ssh HOST sudo -n true`).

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

Check active sessions and balance with the same auth mode you used:

```sh
colab --auth=adc usage
colab --auth=adc stop -s SESSION
```

Omit `--auth=adc` if using local keyring OAuth. Clean up unused GitHub registrations with `runr cleanup OWNER/REPO --apply`.
