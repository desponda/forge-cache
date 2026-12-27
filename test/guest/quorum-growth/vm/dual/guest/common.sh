#!/bin/sh
set -efu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin TMPDIR=/run
fail() {
    printf 'DUAL_FAIL %s\n' "$*" >&2
    for name in router-pool.err router-pool.out relay.err relay.out; do
        [ -n "${out:-}" ] && [ -f "$out/$name" ] || continue
        printf 'DUAL_DIAGNOSTIC name=%s\n' "$name" >&2
        tail -c 4096 "$out/$name" >&2
        printf '\n' >&2
    done
    exit 1
}
hash() { sha256sum "$1" | cut -d " " -f 1; }
bounded_marker() {
    timeout -k 1 "$2" sh -c '
        until test -f "/host/$1"; do sleep .05; done
        test ! -L "/host/$1" && test ! -s "/host/$1"
    ' sh "$1" || fail "marker $1 failed or exceeded its deadline"
}
expect_line() {
    limit=$(($(seconds) + $3))
    while running "$1"; do
        if grep -Eq "$2" "$out/$1.out"; then return; fi
        [ "$(seconds)" -lt "$limit" ] || break
        sleep .05
    done
    fail "missing $1 witness $2"
}
config=/data/catalog.conf
remote=1 prefix=guest- repair=1 pooled=1 loss_order=
first_voter=198.51.100.2
endpoints=http://198.51.100.2:19201,http://198.51.100.3:19202,http://198.51.100.4:19203
source_triple=19101,19102,19103 target_triple=19104,19105,19106
magic=666f7267652d636174616c6f672d636f6e6669672d326100
abort_count=0000000000000000
out=$(mktemp -d /run/dual.XXXXXX)
jobs=$out/jobs
mkdir "$jobs"
growth_helpers_only=1 growth_live_relay=1 growth_tools=${DUAL_TOOLS_DIR:?}
. /host/growth.sh
if [ "${DUAL_BAZEL_LIVE_REPAIR:-0}" = 1 ]; then
    growth_start 950
else
    growth_start 285
fi

growth_failed_job() {
    printf 'DUAL_CHILD_FAILURE name=%s exit=%s\n' "$1" "$2" >&2
    for stream in err out; do
        printf 'DUAL_CHILD_%s %s\n' "$stream" "$1" >&2
        head -c 4096 "$out/$1.$stream" >&2
        printf '\n' >&2
    done
    fail "$1 exited $2"
}
