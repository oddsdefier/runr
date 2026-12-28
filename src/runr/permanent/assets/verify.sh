#!/bin/bash
# Read-only checks for a fresh installation. Run as root.
set -euo pipefail
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
trap 'echo "Verification failed at line $LINENO" >&2' ERR
test "$EUID" = 0
grep -E '^[0-9a-f]{64}  /' /etc/infra-manifest | sha256sum --check --quiet
systemctl is-enabled --quiet infra-access.service
for unit in infra-access docker tailscaled; do systemctl is-active --quiet "$unit"; done
nft list chain inet infra_access input | grep -F 'tcp dport 22 drop' | grep -F tailscale0 >/dev/null
ip=$(tailscale ip -4)
for mount in / /var/lib/docker; do
  available=$(df -Pm "$mount" | awk 'END {print $4}')
  test "$available" -ge 2048
done
no_docker() {
  id "$1" >/dev/null
  if grep -qw docker <<<"$(id -nG "$1")"; then echo "Unexpected Docker access for $1" >&2; exit 1; fi
}
test -f /etc/ci-worker-bootstrap.ready
no_docker ciworker
systemctl is-active --quiet ci-guard
nft list chain inet ci_guard input | grep -F 'br-*' >/dev/null
nft list chain inet ci_guard forward | grep -F 'jump container_egress' >/dev/null
rules=$(nft list chain inet ci_guard container_egress)
for match in tailscale0 169.254.0.0/16 100.64.0.0/10 fc00::/7; do
  grep -F "$match" <<<"$rules" >/dev/null
done
cmp /opt/ci-worker/ci-control /usr/local/sbin/ci-control
echo "Local service, firewall and disk checks passed for $ip"
