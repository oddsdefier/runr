#!/usr/bin/env bash

install_runr() {
    set -euo pipefail
    umask 077
    if [[ "$(uname -s)" != Linux ]]; then
        echo "runr controller requires Linux" >&2
        return 1
    fi
    if (( BASH_VERSINFO[0] < 4 )); then
        echo "runr installer requires Bash 4 or later" >&2
        return 1
    fi
    python3 -I -c 'import sys; sys.version_info >= (3, 12) or sys.exit("runr needs Python 3.12 or later")'

    local repo="${RUNR_REPO:-oddsdefier/runr}"
    local version="${RUNR_VERSION:-}"
    local bin="$HOME/.local/bin" base="$HOME/.local/lib/runr"
    mkdir -p "$bin" "$base"

    local -A commands=([runr]=runr [runr-colab]=colab/colab-runner)
    local name
    for name in "${!commands[@]}"; do
        if [[ -e "$bin/$name" || -L "$bin/$name" ]]; then
            if [[ $(readlink "$bin/$name") != "$base/current/${commands[$name]}" ]]; then
                echo "Refusing to replace $bin/$name" >&2
                return 1
            fi
        fi
    done
    if [[ -e "$base/current" || -L "$base/current" ]] && [[ ! $(readlink "$base/current") =~ ^[0-9a-f]{64}$ ]]; then
        echo "Refusing to replace $base/current" >&2
        return 1
    fi

    local curl_flags=(-qfsSL --proto '=https' --proto-redir '=https' --tlsv1.2 --max-time 120)
    if [[ -z "$version" ]]; then
        local latest_url
        latest_url=$(curl "${curl_flags[@]}" -I -o /dev/null -w '%{url_effective}' "https://github.com/$repo/releases/latest")
        if [[ $latest_url =~ /releases/tag/([^/?#]+) ]]; then
            version="${BASH_REMATCH[1]}"
        else
            echo "Failed to resolve latest release tag for $repo" >&2
            return 1
        fi
    fi

    stage=$(mktemp -d "$base/.install.XXXXXXXX")
    trap 'if [[ -n "${stage:-}" && -d "$stage" ]]; then rm -rf -- "$stage"; fi' EXIT

    local archive_name archive_url checksum_url=""
    if [[ "$version" == main ]]; then
        echo "Warning: installing unverified main branch" >&2
        archive_name="main.tar.gz"
        archive_url="https://github.com/$repo/archive/refs/heads/main.tar.gz"
    else
        if [[ ! $version =~ ^v?[0-9A-Za-z._-]+$ ]]; then
            echo "Invalid version: $version" >&2
            return 1
        fi
        archive_name="runr-${version}.tar.gz"
        archive_url="https://github.com/$repo/releases/download/${version}/${archive_name}"
        checksum_url="https://github.com/$repo/releases/download/${version}/checksums.txt"
    fi

    curl "${curl_flags[@]}" "$archive_url" > "$stage/$archive_name"
    local digest
    digest=$(sha256sum < "$stage/$archive_name")
    digest=${digest%% *}

    if [[ -n "$checksum_url" ]]; then
        curl "${curl_flags[@]}" "$checksum_url" > "$stage/checksums.txt"
        local expected
        expected=$(awk -v f="$archive_name" '$2 == f || $2 == "*" f { print $1; exit }' "$stage/checksums.txt")
        if [[ ! $expected =~ ^[0-9a-f]{64}$ ]]; then
            echo "Missing checksum entry for $archive_name in checksums.txt" >&2
            return 1
        fi
        if [[ "$digest" != "$expected" ]]; then
            echo "Checksum mismatch for $archive_name (got $digest, expected $expected)" >&2
            return 1
        fi
    fi

    mkdir "$stage/source"
    tar -xzf "$stage/$archive_name" --strip-components=1 --no-same-owner --no-same-permissions -C "$stage/source"
    if [[ -n "$(find "$stage/source" -type l -print -quit)" ]]; then
        echo "Invalid runr archive: unexpected symbolic link" >&2
        return 1
    fi
    for name in \
        runr \
        colab/colab-runner \
        src/runr/{__init__,cli,colab,config,github,invite,lock,ssh,trust,worker}.py \
        src/runr/assets/{guard.nft,prepare-host.sh} \
        src/runr/assets/images/{general,browser}.Dockerfile \
        src/runr/permanent/{__init__,access,install,render}.py \
        src/runr/permanent/assets/{access.sh,bootstrap.sh,browser.conf,browser.yaml,ci-control,ci-images.service,ci-images.timer,db.conf,db.yaml,enable-images.sh,general.conf,general.yaml,health.py.in,prepare-images.sh,supervisor.py.in,update.sh,verify.sh,worker.sh.in}; do
        if [[ ! -s "$stage/source/$name" || -L "$stage/source/$name" ]]; then
            echo "Invalid runr archive entry: $name" >&2
            return 1
        fi
    done
    chmod 700 "$stage/source/runr" "$stage/source/src/runr/worker.py" "$stage/source/colab/colab-runner"

    if [[ ! -d "$base/$digest" ]]; then
        mv -T "$stage/source" "$base/$digest"
    fi
    ln -s "$digest" "$stage/current"
    mv -Tf "$stage/current" "$base/current"
    for name in "${!commands[@]}"; do
        if [[ ! -L "$bin/$name" ]]; then
            ln -sT "$base/current/${commands[$name]}" "$bin/$name"
        fi
    done

    local entry old
    for entry in "$base"/*; do
        old=${entry##*/}
        if [[ $old =~ ^[0-9a-f]{64}$ && "$old" != "$digest" && -d "$entry" && ! -L "$entry" ]]; then
            rm -rf -- "$entry"
        fi
    done

    rm -rf -- "$stage"
    stage=""

    echo "Installed runr $version and runr-colab in $bin" >&2
    if [[ :$PATH: != *":$bin:"* ]]; then
        echo 'To use both commands, run export PATH="$HOME/.local/bin:$PATH"' >&2
    fi
    if (( $# )); then
        "$bin/runr" "$@"
    fi
}

install_runr "$@"
