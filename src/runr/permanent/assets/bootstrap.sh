#!/bin/bash
set -euo pipefail
[[ $EUID == 0 && ${1:-} == prepare-ci-worker && $# -eq 4 ]] || exit 2
IFS= read -r enrollment_key
exec </dev/null
host=$2
repo=$3
mode=$4
[[ $host =~ ^[a-z][a-z0-9-]{0,30}[a-z0-9]$ && "$host" != localhost ]] || exit 2
[[ $repo =~ ^[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9_][A-Za-z0-9_.-]{0,99}$ ]] || exit 2
case "$mode" in
  new|resume) ;;
  *) exit 2 ;;
esac
exec 3>&1 1>&2
trap 'echo "Bootstrap stopped at line $LINENO" >&2' ERR
trap 'rm -f -- /etc/apt/keyrings/ci-docker.asc.pending /etc/apt/keyrings/ci-tailscale.gpg.pending' EXIT
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
export DEBIAN_FRONTEND=noninteractive
umask 022
. /etc/os-release
case "$ID:$VERSION_CODENAME" in
  ubuntu:jammy|ubuntu:noble|debian:bookworm|debian:trixie) ;;
  *) echo "Unsupported OS: $PRETTY_NAME"; exit 1 ;;
esac
arch=$(dpkg --print-architecture)
case "$arch" in
  amd64|arm64) ;;
  *) echo "Unsupported architecture: $arch"; exit 1 ;;
esac
test -d /run/systemd/system
exec 9>/run/ci-bootstrap.lock
flock -n 9
marker=/etc/ci-worker-bootstrap
identity="v2 $host $repo"
if [[ -f $marker ]]; then
  test "$(cat "$marker")" = "$identity"
else
  [[ $4 == new ]] || { echo "Alias already in use or worker identity missing"; exit 1; }
  for path in /etc/infra-manifest /etc/infra-access.nft /etc/systemd/system/infra-access.service /usr/local/sbin/infra-verify \
              /etc/systemd/system/infra-verify.{timer,service} /etc/apt/apt.conf.d/90-infra-upgrades \
              /home/ciworker /etc/docker /opt/ci-worker /var/lib/ci-worker /var/lib/docker /var/lib/tailscale \
              /etc/sudoers.d/ciworker /usr/local/sbin/ci-control \
              /etc/apt/sources.list.d/{docker,tailscale}.list /etc/apt/sources.list.d/docker.sources; do
    if [[ -e "$path" || -L "$path" ]]; then
      echo "Expected a fresh dedicated VPS (found $path)"
      exit 1
    fi
  done
  if getent passwd ciworker || command -v docker || command -v tailscale || command -v containerd; then
    echo "Expected a fresh dedicated VPS"
    exit 1
  fi
  test "$(df -Pm /var/lib | awk 'END {print $4}')" -ge 14336
  test "$(cat /proc/sys/user/max_user_namespaces)" -gt 0
  printf '%s\n' "$identity" > "$marker"
fi

if [[ ! -f /etc/ci-worker-bootstrap.ready ]]; then
  apt-get -o DPkg::Lock::Timeout=180 update
  apt-get -o DPkg::Lock::Timeout=180 install -y --no-install-recommends \
    ca-certificates unattended-upgrades curl jq sudo util-linux diffutils nftables kmod iproute2 iptables uidmap fuse-overlayfs
  for module in fuse tun; do
    [[ -c /dev/$module || ( $module == tun && -c /dev/net/tun ) ]] || modprobe "$module"
  done
  test -c /dev/fuse
  test -c /dev/net/tun
  cat >/etc/apt/apt.conf.d/90-infra-upgrades <<'APT'
APT::Periodic::Update-Package-Lists "1";
APT::Periodic::Unattended-Upgrade "1";
Unattended-Upgrade::Automatic-Reboot "false";
APT
  systemctl enable --now apt-daily.timer apt-daily-upgrade.timer
  install -d -m 755 /etc/apt/keyrings
  test ! -L /etc/apt/keyrings/ci-docker.asc.pending
  rm -f -- /etc/apt/keyrings/ci-docker.asc.pending
  curl -fsSL --proto '=https' --proto-redir '=https' --tlsv1.2 --max-time 60 --max-filesize 1048576 \
    "https://download.docker.com/linux/$ID/gpg" -o /etc/apt/keyrings/ci-docker.asc.pending
  echo "1500c1f56fa9e26b9b8f42452a553675796ade0807cdce11975eb98170b3a570  /etc/apt/keyrings/ci-docker.asc.pending" | sha256sum -c -
  mv /etc/apt/keyrings/ci-docker.asc.pending /etc/apt/keyrings/ci-docker.asc
  test ! -L /etc/apt/keyrings/ci-tailscale.gpg.pending
  rm -f -- /etc/apt/keyrings/ci-tailscale.gpg.pending
  curl -fsSL --proto '=https' --proto-redir '=https' --tlsv1.2 --max-time 60 --max-filesize 1048576 \
    "https://pkgs.tailscale.com/stable/$ID/$VERSION_CODENAME.noarmor.gpg" -o /etc/apt/keyrings/ci-tailscale.gpg.pending
  echo "3e03dacf222698c60b8e2f990b809ca1b3e104de127767864284e6c228f1fb39  /etc/apt/keyrings/ci-tailscale.gpg.pending" | sha256sum -c -
  mv /etc/apt/keyrings/ci-tailscale.gpg.pending /etc/apt/keyrings/ci-tailscale.gpg
  echo "deb [arch=$arch signed-by=/etc/apt/keyrings/ci-docker.asc] https://download.docker.com/linux/$ID $VERSION_CODENAME stable" > /etc/apt/sources.list.d/docker.list
  echo "deb [signed-by=/etc/apt/keyrings/ci-tailscale.gpg] https://pkgs.tailscale.com/stable/$ID $VERSION_CODENAME main" > /etc/apt/sources.list.d/tailscale.list
  apt-get -o DPkg::Lock::Timeout=180 update
  apt-get -o DPkg::Lock::Timeout=180 install -y --no-install-recommends \
    docker-ce docker-ce-cli containerd.io docker-compose-plugin docker-buildx-plugin tailscale
  systemctl enable --now docker.service tailscaled.service
  if ! id ciworker >/dev/null 2>&1; then
    useradd --create-home --shell /bin/bash ciworker
  fi
  if grep -qw docker <<<"$(id -nG ciworker)"; then exit 1; fi
  install -d -m 755 /etc/docker
  if [[ ! -e /etc/docker/daemon.json ]]; then
    echo '{"log-driver":"local","dns":["1.1.1.1","8.8.8.8"]}' >/etc/docker/daemon.json
    systemctl restart docker
  fi
  rule=$(mktemp /etc/sudoers.d/.ciworker.XXXXXXXX)
  echo 'ciworker ALL=(root) NOPASSWD: /usr/local/sbin/ci-control' > "$rule"
  chmod 440 "$rule"
  visudo -cf "$rule"
  mv "$rule" /etc/sudoers.d/ciworker
  if [[ -n "$enrollment_key" ]]; then
    tailscale up --ssh --hostname="$host" --timeout=10m --auth-key=file:/dev/stdin <<<"$enrollment_key"
  else
    echo "Approve the Tailscale sign-in link below using the controller's tailnet."
    tailscale up --ssh --hostname="$host" --timeout=10m
  fi
  touch /etc/ci-worker-bootstrap.ready
fi
systemctl is-active --quiet docker.service
systemctl is-active --quiet tailscaled.service
tailscale ip -4 >&3
