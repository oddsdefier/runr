images=(runr-general:current)
if [[ -f "$stage/browser.yaml" ]]; then
  docker compose -f "$stage/browser.yaml" config -q
  images+=(runr-browser:current)
fi
engine=$(docker compose -f "$stage/db.yaml" config --images engine)
[[ $engine =~ ^docker@sha256:[0-9a-f]{64}$ ]]
if [[ -d "$target" ]]; then
  for file in ci-images.service ci-images.timer; do
    cmp "$stage/$file" "/etc/systemd/system/$file"
  done
  systemctl is-enabled --quiet ci-images.timer
  systemctl is-active --quiet ci-images.timer
  docker image inspect "$engine" "${images[@]}" >/dev/null
else
  for file in ci-images.service ci-images.timer; do
    test ! -e "/etc/systemd/system/$file"
    test ! -L "/etc/systemd/system/$file"
  done
  docker pull "$engine" >&2
  bash "$stage/update.sh" >&2
fi
