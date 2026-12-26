#!/bin/sh
. /host/common.sh
phase=$1 boot=$2
. /host/outage.sh
. /host/outage-control.sh
. /host/debt.sh

report() {
    file=$out/$2
    [ "$(wc -c <"$file")" -le 49152 ] || fail 'oversized serial evidence'
    printf 'DUAL_REPORT %s\n' "$1"
    cat "$file"
    printf 'DUAL_REPORT_END %s\n' "$1"
}
status_check() {
    launch "$1" 4096 /host/forge-service guest-quorum-status "$config"
    complete "$1" 12 4096
    grep -F '"state":"active"' "$out/$1.out" | grep -E '"generation":2([,}])' |
        grep -E '"objects":10([,}])' | grep -E '"actions":10([,}])' | grep -E '"acks":2([,}])' |
        grep -E "\"repairs\":$2([,}])" >/dev/null || fail "wrong shared catalog at $1"
}
launch relay 65536 /host/relay control
expect_line relay '^LAB_RELAY_READY role=control$' 8
bounded_marker peers-ready 45
case "$phase" in
    fresh)
        [ ! -e "$config" ] && [ ! -L "$config" ] || fail 'control bootstrap already exists'
        launch init 4096 /host/forge-service guest-quorum-init "$config"
        complete init 24 4096
        timeout -k 1 5 sync
        ;;
    reopen) [ -f "$config" ] && [ ! -L "$config" ] || fail 'missing original bootstrap';;
esac
bootstrap_pins
printf 'DUAL_BOOTSTRAP sha=%s data=%s\n' "$base" "$(base64 <"$config" | tr -d '\n')"
bounded_marker go 45

if [ "$phase" = fresh ]; then
    probe seed seed 255 1
    report seed seed.jsonl
    launch prepare 4096 /host/forge-service guest-quorum-prepare "$config" 1 1 "$target_triple"
    complete prepare 24 4096
    snapshot_config route-pending
    route_pins route-pending pending
    pending_rev=$(cat "$out/route-pending.revision")
    printf 'DUAL_PENDING revision=%s sha=%s\n' "$pending_rev" "$(hash "$out/route-pending.bin")"

    launch held 4096 /host/client held
    expect_line held '^DUAL_PREFIX port=[1-9][0-9]* wire_bytes=16384$' 10
    held_prefix=$(cat "$out/held.out")
    port=$(printf '%s\n' "$held_prefix" | sed -n 's/^DUAL_PREFIX port=\([0-9]*\) wire_bytes=16384$/\1/p')
    grep -E "^LAB_RELAY_CONNECT id=[0-9]+ client=127\.0\.0\.1:$port backend=203\.0\.113\.12:19000$" "$out/relay.out" |
        grep -q . || fail 'held client did not reach B'
    printf '%s\nDUAL_ARM port=%s\n' "$held_prefix" "$port"
    complete held 36 4096
    # The prefix receipt was already published before the fault.
    sed '1d' "$out/held.out"
    retry_port=$(sed -n 's/^DUAL_RETRY port=\([1-9][0-9]*\) bytes=131072 id=255 sha256=[0-9a-f]*$/\1/p' "$out/held.out")
    [ -n "$retry_port" ] || fail 'missing retry socket'
    retry_id=$(sed -n "s/^LAB_RELAY_CONNECT id=\([1-9][0-9]*\) client=127\.0\.0\.1:$retry_port backend=203\.0\.113\.11:19000$/\1/p" "$out/relay.out")
    case "$retry_id" in ''|*[!0-9]*) fail 'missing or ambiguous A route for retry';; esac
    expect_line relay "^LAB_RELAY_CLOSED id=$retry_id kind=(Eof|ConnectionReset|BrokenPipe|NotConnected)$" 5
    probe pending-write seed 254 1
    report pending-write pending-write.jsonl
    snapshot_config route-pending-after
    cmp -s "$out/route-pending.bin" "$out/route-pending-after.bin" &&
        cmp -s "$out/route-pending.revision" "$out/route-pending-after.revision" || fail 'pending fence changed'
    for owner in 1 2 3 4 5 6; do
        launch "pending-owner-$owner" 2048 /host/client direct "$owner" 254
        complete "pending-owner-$owner" 11 2048
        cat "$out/pending-owner-$owner.out"
    done
    printf 'DUAL_PENDING_WRITE revision=%s\n' "$pending_rev"
    bounded_marker a-replaced 20

    launch grow 4096 /host/forge-service guest-quorum-grow "$config" 1 1 "$target_triple"
    complete grow 55 4096
    snapshot_config route-committed
    route_pins route-committed committed
    cmp -s "$out/route-pending.pins" "$out/route-committed.pins" ||
        [ "$(sed -n '1,2p' "$out/route-pending.pins")" = "$(sed -n '1,2p' "$out/route-committed.pins")" ] ||
        fail 'committed owner pins changed'
    rev=$(cat "$out/route-committed.revision")
    [ "$rev" -gt "$pending_rev" ] || fail 'CONFIG did not advance'
    printf 'DUAL_COMMITTED revision=%s sha=%s\n' "$rev" "$(hash "$out/route-committed.bin")"
    probe committed verify 254 2
    disconnect_pair
    launch outage 131072 /host/quorum-growth-probe guest-pool outage
    complete outage 90 131072
    sh /host/outage-evidence.sh "$out/outage.out" pooled || fail 'invalid first-ack outage rows'
    report outage outage.out
    status_check debt-six 6
    report status-six debt-six.out
    check_debt live 6
    printf 'DUAL_DEBT count=6\n'
    restore_owner
    drain_limit=$(($(seconds) + 45))
    n=0
    while :; do
        n=$((n + 1))
        launch "drain-$n" 4096 /host/forge-service guest-quorum-status "$config"
        complete "drain-$n" 12 4096
        if grep -Eq '"repairs":0([,}])' "$out/drain-$n.out"; then break; fi
        [ "$(seconds)" -lt "$drain_limit" ] && [ "$n" -lt 90 ] || fail 'debt drain deadline'
        sleep .25
    done
    status_check debt-zero 0
    report status-zero debt-zero.out
    check_debt repaired 0
    printf 'DUAL_DEBT count=0\n'
    direct_probe direct-fresh 254 10 8
    report direct direct-fresh.jsonl
    restore_voter
    snapshot_config route-recovered
    cmp -s "$out/route-committed.bin" "$out/route-recovered.bin" &&
        cmp -s "$out/route-committed.revision" "$out/route-recovered.revision" || fail 'CONFIG changed during recovery'
    {
        printf '%s %s %s\n' "$rev" "$(hash "$out/route-committed.bin")" "$base"
        sed -n '1,2p' "$out/route-committed.pins"
    } >/data/dual-fresh
else
    [ -f /data/dual-fresh ] && [ ! -L /data/dual-fresh ] || fail 'missing previous controller receipt'
    snapshot_config route-committed
    route_pins route-committed committed
    rev=$(cat "$out/route-committed.revision")
    {
        printf '%s %s %s\n' "$rev" "$(hash "$out/route-committed.bin")" "$base"
        sed -n '1,2p' "$out/route-committed.pins"
    } >"$out/dual-reopen"
    cmp -s /data/dual-fresh "$out/dual-reopen" || fail 'cold CONFIG changed'
    status_check cold-zero 0
    report status-zero cold-zero.out
    printf 'DUAL_COLD revision=%s sha=%s\n' "$rev" "$(hash "$out/route-committed.bin")"
    probe cold verify 254 10
    report cold cold.jsonl
    direct_probe direct-cold 254 10 8
    report direct direct-cold.jsonl
fi
stop_server relay TERM 143 5 49152
report relay relay.out
printf 'DUAL_CONTROL_COMPLETE boot=%s\n' "$boot"
