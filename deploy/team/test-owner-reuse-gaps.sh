#!/bin/bash
# Exercise the installed owner launcher with a fake service and no listeners.
set -euo pipefail
[[ $(uname -s) == Linux ]] || { echo 'test-owner-reuse-gaps.sh requires Linux' >&2; exit 1; }
umask 077
kit=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/forge-team-cache
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
root=$tmp/state
bin=$tmp/bin
mkdir -m 700 "$root" "$bin" "$root/extra.claimed"
printf '%s\n' forge-team-cache-v1 >"$root/bootstrap.complete"
printf '%s\n' forge-team-cache-extra-v1 >"$root/extra.complete"
for slot in {1..6}; do
    mkdir -m 700 "$root/owner-$slot"
done

cat >"$bin/forge-service" <<'STUB'
#!/bin/bash
set -euo pipefail
[[ $# == 2 && $1 == */state/owner-[1-6] ]]
: >"$1/invoked"
slot=${1##*-}
[[ $2 == "1910$slot" ]]
[[ $FORGE_REQUIRE_EXISTING_STORE == 1 && $FORGE_PREFILL_SOURCE == 1 ]]
[[ $FORGE_MAX_BYTES == 1073741824 && $FORGE_MAX_OBJECTS == 65536 && $FORGE_MAX_PARTS == 262144 ]]
[[ -z ${FORGE_LARGE_BLOBS+x} && -z ${FORGE_TRACK_OWNERS+x} && -z ${FORGE_RETENTION+x} ]]
[[ -z ${FORGE_INVENTORY_PORT+x} && -z ${ETCD_DATA_DIR+x} && -z ${FORGE_TEST_AMBIENT+x} ]]
printf 'slot=%s reuse=%s\n' "$slot" "${FORGE_REUSE_GAPS-unset}"
STUB
chmod 700 "$bin/forge-service"

export FORGE_REUSE_GAPS=1 FORGE_REQUIRE_EXISTING_STORE=0 FORGE_PREFILL_SOURCE=0
export FORGE_MAX_BYTES=1 FORGE_MAX_OBJECTS=1 FORGE_MAX_PARTS=1
export FORGE_LARGE_BLOBS=1 FORGE_TRACK_OWNERS=1 FORGE_RETENTION=fifo
export FORGE_INVENTORY_PORT=9900 ETCD_DATA_DIR=/unused FORGE_TEST_AMBIENT=should-not-leak
magic=forge-team-reuse-gaps-v1

run() { timeout --kill-after=1s 5s "$kit" "$root" "$bin" owner "$1"; }

starts() {
    local slot=$1 expected=$2 actual
    actual=$(run "$slot")
    if [[ $actual != "slot=$slot reuse=$expected" ]]; then
        printf 'owner %s: expected reuse=%s, got %s\n' "$slot" "$expected" "$actual" >&2
        exit 1
    fi
}

refuses() {
    local label=$1 status=0
    rm -f -- "$root/owner-6/invoked"
    run 6 >"$tmp/out" 2>"$tmp/err" || status=$?
    if [[ $status != 1 || -s $tmp/out || -e $root/owner-6/invoked ]] ||
        ! grep -Eiq 'reuse[-_]gaps' "$tmp/err"; then
        printf 'owner 6 did not refuse %s before exec (exit %s)\n' "$label" "$status" >&2
        cat "$tmp/err" >&2
        exit 1
    fi
    # A malformed marker must affect only the selected slot.
    starts 2 1
    starts 4 unset
}

for slot in {1..6}; do starts "$slot" unset; done
export FORGE_REUSE_GAPS=0
printf '%s\n' "$magic" >"$root/owner-2.reuse-gaps"
marker=$root/owner-6.reuse-gaps
printf '%s\n' "$magic" >"$marker"
for slot in 2 6; do starts "$slot" 1; done
for slot in 1 3 4 5; do starts "$slot" unset; done

chmod 644 "$marker"
refuses 'a mode-0644 marker'
chmod 400 "$marker"
refuses 'a mode-0400 marker'
chmod 600 "$marker"
if ((EUID == 0)) && chown 65534 "$marker" 2>/dev/null; then
    refuses 'a marker owned by another UID'
    chown "$EUID" "$marker"
fi

printf '%s' "$magic" >"$marker"
refuses 'a missing line feed'
printf '%s\n\n' "$magic" >"$marker"
refuses 'an extra line feed'
printf '%s\000' "$magic" >"$marker"
refuses 'a NUL replacing the line feed'
printf '%s\n' "${magic%1}2" >"$marker"
refuses 'wrong version bytes with the same size'

printf '%s\n' "$magic" >"$marker"
ln "$marker" "$tmp/link-source"
refuses 'a hard-linked marker'
rm -- "$marker"
ln -s "$root/owner-2.reuse-gaps" "$marker"
refuses 'a symlink to a valid marker'
rm -- "$marker"
ln -s "$tmp/absent" "$marker"
refuses 'a dangling symlink'
rm -- "$marker"
mkdir "$marker"
refuses 'a directory'
rmdir "$marker"
mkfifo "$marker"
refuses 'a named pipe'
rm -- "$marker"
starts 6 unset
starts 2 1

printf 'team owner gap reuse checks passed\n'
