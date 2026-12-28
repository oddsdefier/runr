#!/bin/bash
set -euo pipefail
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
test "$EUID" = 0
test "$(tailscale ip -4)" = "$2"
exec 8>/run/infra-access.lock
flock -n 8
unit=/etc/systemd/system/infra-access.service
rules=/etc/infra-access.nft
rollback=infra-access-rollback
if [[ $1 == prepare && ! -e $unit ]]; then
  test ! -L "$unit"
  test ! -L "$rules"
  if nft list table inet infra_access >/dev/null 2>&1; then exit 1; fi
  ports=$(sshd -T | awk '$1=="port"{print $2}')
  test "$ports" = 22
  cat >"$rules" <<'NFT'
table inet infra_access
flush table inet infra_access
table inet infra_access {
  chain input {
    type filter hook input priority -20; policy accept;
    iifname != { "lo", "tailscale0" } tcp dport 22 drop
  }
}
NFT
  nft -c -f "$rules"
  systemd-run --unit="$rollback" --on-active=180s /usr/sbin/nft delete table inet infra_access
  nft -f "$rules"
  exit
fi
nft list chain inet infra_access input | grep -F 'tcp dport 22 drop' | grep -F tailscale0
if [[ $1 == confirm && ! -e $unit ]]; then
  systemctl is-active --quiet "$rollback.timer"
  cat >"$unit" <<'UNIT'
[Unit]
Description=Restrict SSH to Tailscale and loopback
Before=ssh.service ssh.socket sshd.service
DefaultDependencies=no
After=local-fs.target nftables.service
[Service]
Type=oneshot
ExecStart=/usr/sbin/nft -f /etc/infra-access.nft
RemainAfterExit=yes
[Install]
WantedBy=multi-user.target
UNIT
  systemctl daemon-reload
  systemctl enable --now infra-access.service
  systemctl stop "$rollback.timer"
fi
systemctl is-enabled --quiet infra-access.service
systemctl is-active --quiet infra-access.service
if [[ $1 == confirm && ! -e /usr/local/sbin/infra-verify ]]; then
  cat >/usr/local/sbin/infra-verify <<'VERIFY'
# VERIFY_SCRIPT
VERIFY
  chmod 755 /usr/local/sbin/infra-verify
  cat >/etc/systemd/system/infra-verify.service <<'UNIT'
[Unit]
Description=Verify private services, firewall and disk space
After=docker.service tailscaled.service infra-access.service
[Service]
Type=oneshot
ExecStart=/usr/local/sbin/infra-verify
UNIT
  cat >/etc/systemd/system/infra-verify.timer <<'UNIT'
[Unit]
Description=Check private services after boot and every hour
[Timer]
OnBootSec=3min
OnUnitActiveSec=1h
[Install]
WantedBy=timers.target
UNIT
  systemctl daemon-reload
  systemctl enable --now infra-verify.timer
  {
    echo 'infrastructure-version=2'
    dpkg-query -W docker-ce tailscale unattended-upgrades
    sha256sum /etc/infra-access.nft /usr/local/sbin/infra-verify
    sha256sum /opt/ci-worker/* /usr/local/sbin/ci-control
  } >/etc/infra-manifest
fi
if [[ $1 == verify ]]; then /usr/local/sbin/infra-verify; fi
