#!/bin/sh
. /host/common.sh
. /host/spool.sh
phase=$1 boot=$2
[ "$DUAL_PROFILE" = shared-large-append-v1 ] || fail 'unexpected controller profile'
magic=666f7267652d636174616c6f672d636f6e6669672d324c00
copy_spool=/data/copy-spool
receipt=/data/dual-large-fresh

catalog() {
    name=$1 verb=$2
    shift 2
    launch "$name" 4096 /host/forge-service "guest-quorum-$verb" --large "$config" "$@"
}

report() {
    printf 'DUAL_REPORT %s\n' "$1"
    cat "$out/$1.out"
    printf 'DUAL_REPORT_END %s\n' "$1"
}

route_witness() {
    printf 'DUAL_LARGE_CONFIG phase=%s revision=%s data=%s\n' \
        "$1" "$(cat "$out/$2.revision")" "$(base64 <"$out/$2.bin" | tr -d '\n')"
}

large_probe() {
    launch "$1" 16384 /host/client "$1" "$config" "$2"
    # The client enforces 32 seconds. The shell clock rounds down to whole seconds.
    complete "$1" 33 16384
    [ -s "$out/$1.out" ] && [ "$(tail -c 1 "$out/$1.out" | od -An -tx1 | tr -d ' ')" = 0a ] ||
        fail "missing client report for $1"
    # Keep client stdout from forging or delimiting controller evidence.
    awk '/^DUAL_/ { exit 1 }' "$out/$1.out" || fail "invalid client report for $1"
    if [ "$#" = 3 ]; then
        [ "$(wc -l <"$out/$1.out")" -eq "$3" ] || fail "wrong $1 report count"
        [ ! -s "$out/$1.err" ] || growth_failed_job "$1" unexpected-stderr
    fi
    report "$1"
}

status_check() {
    catalog "$1" status
    complete "$1" 12 4096
    [ "$(wc -l <"$out/$1.out")" -eq 1 ] &&
        grep -F "\"state\":\"$2\"" "$out/$1.out" |
        grep -E "\"generation\":$3([,}])" | grep -E "\"objects\":$4([,}])" |
        grep -E '"actions":1([,}])' | grep -E '"repairs":0([,}])' | grep -E '"acks":2([,}])' |
        grep -E "\"revision\":$5([,}])" >/dev/null || fail "unexpected shared-large catalog at $1"
    report "$1"
}

launch relay 65536 /host/relay control
expect_line relay '^LAB_RELAY_READY role=control$' 8
bounded_marker peers-ready 45
case "$phase" in
    fresh)
        [ ! -e "$config" ] && [ ! -L "$config" ] &&
            [ ! -e "$receipt" ] && [ ! -L "$receipt" ] || fail 'controller already initialized'
        mkdir "$copy_spool"
        spool_empty "$copy_spool"
        catalog init init
        complete init 24 4096
        ;;
    reopen|disk-loss|live-loss|live-repair)
        [ -f "$receipt" ] && [ ! -L "$receipt" ] && [ "$(wc -c <"$receipt")" -le 160 ] ||
            fail 'missing or invalid fresh controller receipt'
        spool_empty "$copy_spool"
        ;;
    *) fail 'unexpected phase';;
esac
bootstrap_pins
printf 'DUAL_BOOTSTRAP sha=%s data=%s\n' "$base" "$(base64 <"$config" | tr -d '\n')"
bounded_marker go 45

if [ "$phase" = fresh ]; then
    large_probe large-seed "$config"
    snapshot_config large-before-prepare
    before_rev=$(cat "$out/large-before-prepare.revision")
    status_check large-seeded-status active 1 2 "$before_rev"
    catalog prepare prepare 1 1 "$target_triple"
    complete prepare 24 4096
    snapshot_config large-prepared
    route_pins large-prepared pending
    pending_rev=$(cat "$out/large-prepared.revision")
    [ "$pending_rev" -gt "$before_rev" ] &&
        [ "$(cat "$out/prepare.out")" = "state=copying generation=1 weight=1 revision=$pending_rev" ] ||
        fail 'prepare did not establish the expected CONFIG'
    printf 'DUAL_PENDING revision=%s sha=%s\n' "$pending_rev" "$(hash "$out/large-prepared.bin")"
    route_witness prepared large-prepared

    large_probe large-pending "$out/large-prepared.bin"
    snapshot_config large-pending-after
    cmp -s "$out/large-prepared.bin" "$out/large-pending-after.bin" &&
        cmp -s "$out/large-prepared.revision" "$out/large-pending-after.revision" ||
        fail 'prepared CONFIG changed during client traffic'
    status_check large-pending-status copying 1 4 "$pending_rev"
    spool_empty "$copy_spool"
    launch grow 4096 env FORGE_MIRROR_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$copy_spool" \
        "$growth_tools/forge-service" guest-quorum-grow --large "$config" 1 1 "$target_triple"
    complete grow 85 4096
    [ "$(cat "$out/grow.out")" = 'state=active generation=2 covered=4 scanned=4 moving=3 logical_bytes=33554625' ] ||
        fail 'unexpected large copy coverage'
    report grow
    spool_empty "$copy_spool"

    snapshot_config large-committed
    route_pins large-committed committed
    rev=$(cat "$out/large-committed.revision")
    head -n 2 "$out/large-prepared.pins" >"$out/prepared-roster"
    head -n 2 "$out/large-committed.pins" >"$out/committed-roster"
    [ "$rev" -gt "$pending_rev" ] && cmp -s "$out/prepared-roster" "$out/committed-roster" ||
        fail 'committed CONFIG did not advance with the prepared pins'
    printf 'DUAL_COMMITTED revision=%s sha=%s\n' "$rev" "$(hash "$out/large-committed.bin")"
    route_witness committed large-committed
    status_check large-active-status active 2 4 "$rev"
    large_probe large-active "$out/large-committed.bin"
else
    snapshot_config large-committed
    route_pins large-committed committed
    rev=$(cat "$out/large-committed.revision")
    printf '%s %s %s\n' "$rev" "$(hash "$out/large-committed.bin")" "$base" >"$out/reopen"
    cmp -s "$receipt" "$out/reopen" || fail 'cold CONFIG or bootstrap changed'
    printf 'DUAL_COLD revision=%s sha=%s\n' "$rev" "$(hash "$out/large-committed.bin")"
    route_witness cold large-committed
    status_check large-cold-status active 2 4 "$rev"
    if [ "$phase" = disk-loss ]; then
        . /host/disk-loss.sh
        disk_loss_controller
    elif [ "$phase" = live-loss ]; then
        . /host/live-loss.sh
        live_loss_controller
    elif [ "$phase" = live-repair ]; then
        . /host/debt.sh
        . /host/live-repair.sh
        if [ "${DUAL_BAZEL_LIVE_REPAIR:-0}" = 1 ]; then
            [ -f /host/bazel-live-repair.sh ] && [ ! -L /host/bazel-live-repair.sh ] ||
                fail 'missing staged Bazel live-repair controller'
            . /host/bazel-live-repair.sh
            bazel_live_repair_controller
        else
            live_repair_controller
        fi
    else
        large_probe large-cold "$out/large-committed.bin"
    fi
fi
snapshot_config large-final
final=large-committed
if [ "$phase" = disk-loss ]; then final=large-recovered; fi
cmp -s "$out/$final.bin" "$out/large-final.bin" &&
    cmp -s "$out/$final.revision" "$out/large-final.revision" || fail 'final CONFIG changed'
spool_empty "$copy_spool"
printf 'DUAL_LARGE_SPOOL slot=1 boot=%s path=%s empty=1\n' "$boot" "$copy_spool"
stop_server relay TERM 143 5 49152
if [ "$phase" = fresh ]; then
    pending_receipt=$(mktemp /data/.dual-large.XXXXXX)
    printf '%s %s %s\n' "$rev" "$(hash "$out/large-committed.bin")" "$base" >"$pending_receipt"
    mv "$pending_receipt" "$receipt"
    timeout -k 1 5 sync
fi
printf 'DUAL_CONTROL_COMPLETE boot=%s\n' "$boot"
