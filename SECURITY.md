# Security policy

## Reporting a vulnerability

Report security issues privately through GitHub's [private vulnerability reporting](https://github.com/oddsdefier/runr/security/advisories/new) for this repository.
Do not open a public issue for a security bug.
Include the `runr --version` output, the mode you use, and clear reproduction steps.

## Supported versions

Only the latest release receives security fixes.

## What a job can access

Only run trusted private workflows. Review pull request triggers, third-party actions and repository writers.
A job can read any secrets and tokens its workflow supplies.
GitHub explains the risks of [self-hosted runners](https://docs.github.com/en/actions/reference/security/secure-use#hardening-for-self-hosted-runners).

## Registration

Keep GitHub administrator credentials on the controller.
The controller reads workflow runs, jobs and collaborators.
[Creating a runner](https://docs.github.com/en/rest/actions/self-hosted-runners#create-configuration-for-a-just-in-time-runner-for-a-repository) requires repository administration write access.

GitHub gives each runner at most one job. Labels control routing.
Any compatible job can reach a registered runner, even after the controller checks a different job.
Review jobs with broad selectors such as `self-hosted`.
An existing runner can accept work after repository permissions change.

Treat invitations and registration files as secrets. Keep them outside the repository.
If a transfer fails, `runr` tries to delete the unused registration automatically.
Check **Settings > Actions > Runners** for the printed runner name if the controller loses connectivity mid-flight.
Remove unused registrations. Deleting a local file cannot revoke a registration.

## Worker access

Docker jobs use the worker's kernel. The database role has its own rootless Docker engine.
The [bridge rules](src/runr/assets/guard.nft) restrict access to the host, private address ranges, loopback, link-local metadata and Tailscale on standard Docker bridges.
Check custom networks separately. Public endpoints remain reachable.
Trust anyone who controls Docker, the machine or its cached images.

Native jobs share the machine's files, processes and network with other software.
Use a new machine for each native job. Discard it afterward.
Colab uses native execution. A missing Tailscale connection does not block public network access.
