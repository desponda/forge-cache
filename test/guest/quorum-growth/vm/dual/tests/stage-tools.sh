#!/bin/sh
# Copy and validate regular test files without mounting or starting a guest.
set -efu
umask 077
here=$(cd "$(dirname "$0")/.." && pwd -P)
helper=$here/guest/stage-tools.sh
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-exec-test.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
share=$tmp/share
mkdir "$share"
for tool in forge-service quorum-growth-probe etcd etcdctl client relay; do
    printf '%s\n' "$tool" >"$share/$tool"
    checksum=$(sha256sum "$share/$tool")
    printf '%s %d %s\n' "$tool" "$(wc -c <"$share/$tool")" "${checksum%% *}"
done >"$share/executables"
cp "$share/executables" "$tmp/good"

positive() (
    role=$1 phase=$2
    shift 2
    target=$tmp/$role-$phase
    mkdir "$target"
    sh "$helper" "$role" "$phase" "$share" "$target" >"$target/receipts"
    for tool in "$@"; do
        cmp "$target/$tool" "$share/$tool"
        test -x "$target/$tool"
        grep -q "^DUAL_EXEC name=$tool " "$target/receipts"
    done
    test "$(find "$target" -type f -perm -100 | wc -l)" -eq "$#"
    test "$(wc -l <"$target/receipts")" -eq "$#"
)
positive owner fresh forge-service
positive voter reopen etcd etcdctl
positive controller fresh forge-service quorum-growth-probe etcdctl client relay
positive router fresh forge-service etcdctl relay
positive router reopen forge-service etcdctl relay quorum-growth-probe

# The third-boot controller uses the same six-entry executable manifest.
DUAL_PHASE=disk-loss positive controller reopen forge-service quorum-growth-probe etcdctl client relay

reject() {
    target=$tmp/$1
    mkdir "$target"
    if sh "$helper" voter fresh "$share" "$target" >"$target/receipts" 2>"$target/error"; then
        printf 'accepted invalid executable set %s\n' "$1" >&2
        exit 1
    fi
    grep -Fq "$2" "$target/error"
    test ! -s "$target/receipts"
    test -z "$(find "$target" -type f -perm -100 -print)"
    printf 'rejected %s\n' "$1"
}

# Corrupt the second selected binary at constant length. Neither file
# may be made executable or receive a success receipt.
printf 'xxxxxxx\n' >"$share/etcdctl"
reject wrong-digest 'wrong SHA-256 for etcdctl'
printf 'etcdctl\nextra\n' >"$share/etcdctl"
reject longer-source 'wrong length for etcdctl'
printf 'etcdctl\n' >"$share/etcdctl"
mv "$share/etcdctl" "$tmp/external"
ln -s "$tmp/external" "$share/etcdctl"
reject source-symlink 'missing regular etcdctl'
rm "$share/etcdctl"
mv "$tmp/external" "$share/etcdctl"
sed 's/^etcd .*/etcd 33554433 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/' "$tmp/good" >"$share/executables"
reject too-large 'oversized etcd'
cat "$tmp/good" "$tmp/good" >"$share/executables"
reject duplicate-manifest 'invalid executable manifest'
printf 'guest executable staging fixtures passed\n'
