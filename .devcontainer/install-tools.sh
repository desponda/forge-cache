#!/bin/sh
set -eu

[ "$#" -eq 1 ] && [ -d "$1" ] || {
    printf 'usage: install-tools.sh BINDIR\n' >&2
    exit 2
}
bindir=$(cd "$1" && pwd -P)
arch=$(dpkg --print-architecture)
case "$arch" in
    amd64) bazel_arch=x86_64 ;;
    arm64) bazel_arch=arm64 ;;
    *)
        printf 'unsupported development image architecture: %s\n' "$arch" >&2
        exit 1
        ;;
esac

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cd "$scratch"

fetch() {
    curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
        --connect-timeout 10 --max-time 180 --max-filesize "$3" --output "$2" "$1"
}

published_digest() {
    fetch "$1" release.sha256 4096 || return 1
    awk '
        NR == 1 && length($1) == 64 && $1 ~ /^[0-9a-f]+$/ { digest = $1 }
        END { if (NR != 1 || digest == "") exit 1; print digest }
    ' release.sha256
}

verify() {
    printf '%s  %s\n' "$1" "$2" | sha256sum -c - >/dev/null || {
        printf 'checksum mismatch: %s\n' "$2" >&2
        exit 1
    }
}

bazel_version=7.6.1
bazel_url=https://releases.bazel.build/$bazel_version/release/bazel-$bazel_version-linux-$bazel_arch
if [ "$arch" = amd64 ]; then
    # Match the pinned Linux CI artifact.
    bazel_digest=ac6249d1192aea9feaf49dfee2ab50c38cee2454b00cf29bbec985a11795c025
else
    bazel_digest=$(published_digest "$bazel_url.sha256")
fi
fetch "$bazel_url" bazel 268435456
verify "$bazel_digest" bazel

helm_version=v3.18.6
helm_url=https://get.helm.sh/helm-$helm_version-linux-$arch.tar.gz
helm_digest=$(published_digest "$helm_url.sha256")
fetch "$helm_url" helm.tar.gz 268435456
verify "$helm_digest" helm.tar.gz
tar -xOzf helm.tar.gz "linux-$arch/helm" > helm

install -m 0755 bazel helm "$bindir"
