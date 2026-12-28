#!/bin/bash
set -euo pipefail
[[ $EUID == 0 && ${1:-} == prepare-remote-host && -n ${2:-} ]] || exit 2
ssh_user=$2
if [[ "$ssh_user" == ciworker ]]; then
  echo "Refusing restricted ciworker account" >&2
  exit 1
fi
test -s /etc/machine-id
if [[ "$(sha256sum /etc/machine-id | cut -d' ' -f1)" == CONTROLLER_HASH ]]; then
  echo "Refusing to prepare the controller host" >&2
  exit 1
fi
[[ $ssh_user =~ ^[a-z_][a-z0-9_-]{0,30}$ ]] || exit 2
exec 3>&1 1>&2
trap 'echo "Host prepare stopped at line $LINENO" >&2' ERR
key_pending=""
guard_pending=""
unit_pending=""
trap 'rm -f -- "${key_pending:-}" "${guard_pending:-}" "${unit_pending:-}"' EXIT
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
export DEBIAN_FRONTEND=noninteractive
umask 022
machine=$(uname -m)
case "$machine" in
  x86_64|aarch64) ;;
  *) echo "Unsupported architecture: $machine"; exit 1 ;;
esac
if [[ -e /opt/ci-worker || -L /opt/ci-worker ]]; then
  echo "Existing permanent ci-worker installation; refusing temporary host setup"
  exit 1
fi
exec 9>/run/ci-host-prepare.lock
flock -n 9

if command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  containers=$(docker ps -aq)
  [[ -z "$containers" ]] || { echo "Use a dedicated host without containers"; exit 1; }
fi
need_docker=0
if ! command -v docker >/dev/null 2>&1 || ! docker buildx version >/dev/null 2>&1; then
  need_docker=1
fi
need_base=0
for bin in python3 nft; do
  command -v "$bin" >/dev/null 2>&1 || need_base=1
done

if [[ $need_base == 1 || $need_docker == 1 ]]; then
  . /etc/os-release
  case "$ID:$VERSION_CODENAME" in
    ubuntu:jammy|ubuntu:noble|debian:bookworm|debian:trixie) ;;
    *) echo "Unsupported OS for automatic package install: $PRETTY_NAME"; exit 1 ;;
  esac
  arch=$(dpkg --print-architecture)
  case "$arch" in
    amd64|arm64) ;;
    *) echo "Unsupported dpkg architecture: $arch"; exit 1 ;;
  esac
  apt-get -o DPkg::Lock::Timeout=180 update
  apt-get -o DPkg::Lock::Timeout=180 install -y --no-install-recommends \
    ca-certificates curl python3 nftables
fi

if [[ $need_docker == 1 ]]; then
  install -d -m 755 /etc/apt/keyrings
  key_pending=/etc/apt/keyrings/ci-docker.asc.pending
  test ! -L "$key_pending"
  rm -f -- "$key_pending"
  curl -fsSL --proto '=https' --proto-redir '=https' --tlsv1.2 --max-time 60 --max-filesize 1048576 \
    "https://download.docker.com/linux/$ID/gpg" -o "$key_pending"
  echo "1500c1f56fa9e26b9b8f42452a553675796ade0807cdce11975eb98170b3a570  $key_pending" | sha256sum -c -
  mv "$key_pending" /etc/apt/keyrings/ci-docker.asc
  key_pending=""
  if [[ ! -e /etc/apt/sources.list.d/docker.list && ! -e /etc/apt/sources.list.d/docker.sources ]]; then
    echo "deb [arch=$arch signed-by=/etc/apt/keyrings/ci-docker.asc] https://download.docker.com/linux/$ID $VERSION_CODENAME stable" > /etc/apt/sources.list.d/docker.list
  fi
  apt-get -o DPkg::Lock::Timeout=180 update
  apt-get -o DPkg::Lock::Timeout=180 install -y --no-install-recommends \
    docker-ce docker-ce-cli containerd.io docker-buildx-plugin
fi

python3 -c 'import sys; assert sys.version_info >= (3, 10, 12)'
install -d -m 755 /etc/docker
docker_restarted=0
if [[ ! -e /etc/docker/daemon.json ]]; then
  echo '{"log-driver":"local","dns":["1.1.1.1","8.8.8.8"]}' > /etc/docker/daemon.json
  docker_restarted=1
fi
if [[ -d /run/systemd/system ]]; then
  systemctl enable --now docker.service
  if [[ $docker_restarted == 1 ]]; then
    systemctl restart docker.service
  fi
fi
docker info >/dev/null
containers=$(docker ps -aq)
[[ -z "$containers" ]] || { echo "Use a dedicated host without containers"; exit 1; }
docker buildx version >/dev/null

if [[ $ssh_user != root ]]; then
  id "$ssh_user" >/dev/null 2>&1
  if ! grep -qw docker <<<"$(id -nG "$ssh_user")"; then
    usermod -aG docker "$ssh_user"
  fi
fi

guard_pending=$(mktemp /etc/.ci-worker-guard.nft.XXXXXXXX)
cat > "$guard_pending" <<'NFT_EOF'
# CI_GUARD_NFT
NFT_EOF
chmod 644 "$guard_pending"
nft -c -f "$guard_pending"
mv "$guard_pending" /etc/ci-worker-guard.nft
guard_pending=""
nft -f /etc/ci-worker-guard.nft
nft list chain inet ci_guard container_egress >/dev/null

if [[ -d /run/systemd/system ]]; then
  unit_pending=$(mktemp /etc/systemd/system/.ci-guard.service.XXXXXXXX)
  cat > "$unit_pending" <<'UNIT_EOF'
[Unit]
Description=Isolate CI bridges
Before=docker.service
After=local-fs.target nftables.service
[Service]
Type=oneshot
ExecStart=/usr/sbin/nft -f /etc/ci-worker-guard.nft
RemainAfterExit=yes
[Install]
RequiredBy=docker.service
UNIT_EOF
  chmod 644 "$unit_pending"
  mv "$unit_pending" /etc/systemd/system/ci-guard.service
  unit_pending=""
  systemctl daemon-reload
  systemctl enable --now ci-guard.service
fi

echo prepared >&3
