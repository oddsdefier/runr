# Security policy

## Reporting a vulnerability

Report security bugs privately through GitHub's [private vulnerability reporting](https://github.com/oddsdefier/runr/security/advisories/new).
Do not open a public issue. Include `runr --version`, the mode you used, and clear steps to reproduce.

Only the latest release receives security fixes.

## What a job can access

Run only trusted private workflows. A job can read any secret or token its workflow passes in, and GitHub's [self-hosted runner security guide](https://docs.github.com/en/actions/reference/security/secure-use#hardening-for-self-hosted-runners) applies here too.

## Registration

GitHub admin credentials stay on the controller, which needs repository admin write access to [create JIT runner configs](https://docs.github.com/en/rest/actions/self-hosted-runners#create-configuration-for-a-just-in-time-runner-for-a-repository).

Each JIT runner accepts at most one job, routed by labels. Any compatible queued job can claim a registered runner, even if the controller originally spotted a different job ID, so avoid broad selectors like bare `self-hosted`.

Treat invite tickets and manual Colab handoff files as passwords, and keep them outside git repositories. Deleting a local file does not revoke a registration on GitHub. If a transfer fails mid-flight, `runr` tries to delete the runner automatically; run `runr cleanup OWNER/REPO --apply` or check **Settings > Actions > Runners** if the controller lost network access.

## Worker isolation

Docker jobs share the worker's kernel. The permanent `db` role runs its own rootless Docker engine instead of mounting `/var/run/docker.sock`.
The [bridge firewall rules](src/runr/assets/guard.nft) block standard Docker bridges (`docker0`, `br-*`) from reaching the host, private networks, link-local metadata, loopback, and Tailscale. Public internet endpoints remain reachable, and custom-named Docker bridges are not covered automatically.

Native jobs (including Google Colab) share the VM's files, processes, and network with anything else on that machine. Use a fresh disposable VM for each native job and discard it afterward.
