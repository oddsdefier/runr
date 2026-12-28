#!/bin/bash
set -euo pipefail
umask 077
cd "$(dirname "$0")"
exec 8>/run/ci-image-refresh.lock
flock -n 8
curl_args=(-fsS --proto '=https' --proto-redir '=https' --tlsv1.2 --max-time 30 --retry 3)
if [[ -n "${GITHUB_TOKEN:-}" ]]; then
  curl_args+=(-H "Authorization: Bearer ${GITHUB_TOKEN}")
fi
version=$(curl "${curl_args[@]}" 'https://api.github.com/repos/actions/runner/releases?per_page=30' |
  jq -er '[.[] | select((.draft or .prerelease | not) and (.published_at | fromdateiso8601) < now - 7*86400)
    | .tag_name | ltrimstr("v") | select(test("^[0-9]+[.][0-9]+[.][0-9]+$"))]
    | max_by(split(".") | map(tonumber))')
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
profiles=(general)
if [[ -f browser.Dockerfile ]]; then profiles+=(browser); fi
ctx=""
trap 'if [[ -n "$ctx" && -d "$ctx" ]]; then rm -rf -- "$ctx"; fi' EXIT
updated=0
for project in "${profiles[@]}"; do
  recipe="$project.Dockerfile"
  image="runr-$project"
  previous=$(docker image inspect -f '{{index .Config.Labels "ci.version"}}' "$image:current" 2>/dev/null || true)
  if [[ $previous == "$version" ]]; then continue; fi
  test "$(df -Pm /var/lib | awk 'END {print $4}')" -ge 3000
  ctx=$(mktemp -d)
  cp "$recipe" "$ctx/Dockerfile"
  docker build --pull --build-arg "RUNNER_VERSION=$version" --label "ci.version=$version" \
    -t "$image:candidate" "$ctx"
  rm -rf -- "$ctx"
  ctx=""
  reported=$(docker run --rm --network none --cap-drop ALL --security-opt no-new-privileges \
    "$image:candidate" /home/runner/bin/Runner.Listener --version)
  test "$reported" = "$version"
done
for project in "${profiles[@]}"; do
  image="runr-$project"
  previous=$(docker image inspect -f '{{index .Config.Labels "ci.version"}}' "$image:current" 2>/dev/null || true)
  if [[ $previous != "$version" ]]; then
    docker tag "$image:candidate" "$image:current"
    docker image rm "$image:candidate"
    updated=1
  fi
done
if [[ $updated == 1 ]]; then
  docker image prune -f >/dev/null || true
fi
