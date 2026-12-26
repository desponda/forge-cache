#!/bin/sh
# Sourced by the large controller and router A after their normal startup.
# The loopback listener must be absent before pool startup. The Rust relay
# verifies ConnectionRefused on a fresh dial before reporting state=closed.
disk_loss_relay_start() {
    case "$DUAL_PROFILE:$slot:$role" in
        shared-large-append-v1:11:router-a|shared-large-append-v1:12:router-b) ;;
        *) fail 'invalid disk-loss relay role' ;;
    esac
    for marker in candidate-ready owner4-routes-ready; do
        [ ! -e "/host/$marker" ] && [ ! -L "/host/$marker" ] || fail "stale $marker"
    done
    launch relay 65536 /host/relay "$role" --owner4-gated
    expect_line relay "^LAB_RELAY_READY role=$role$" 8
    expect_line relay "^LAB_RELAY_OWNER4 role=$role state=closed$" 5
    disk_loss_relay_receipts closed
    printf 'DUAL_OWNER4_RELAY slot=%s boot=%s state=closed\n' "$slot" "$boot"
}

disk_loss_relay_receipts() {
    closed="LAB_RELAY_OWNER4 role=$role state=closed"
    expected=$closed
    if [ "$1" = open ]; then
        expected=$(printf '%s\nLAB_RELAY_OWNER4 role=%s state=open\n' "$closed" "$role")
    fi
    [ "$(awk '/^LAB_RELAY_OWNER4([[:space:]]|$)/' "$out/relay.out")" = "$expected" ] ||
        fail 'unexpected owner4 relay state sequence'
}

disk_loss_relay_open() {
    bounded_marker candidate-ready 110
    expect_line relay "^LAB_RELAY_OWNER4 role=$role state=open$" 5
    disk_loss_relay_receipts open
    printf 'DUAL_OWNER4_RELAY slot=%s boot=%s state=open\n' "$slot" "$boot"
}

disk_loss_pins() {
    [ -f /host/recovery-pins ] && [ ! -L /host/recovery-pins ] &&
        [ "$(wc -c </host/recovery-pins)" -eq 130 ] || fail 'invalid recovery pin file'
    {
        IFS= read -r old && IFS= read -r new
    } </host/recovery-pins || fail 'missing recovery pins'
    for pin in "$old" "$new"; do
        [ "${#pin}" -eq 64 ] || fail 'wrong recovery pin length'
        case "$pin" in *[!0-9a-f]*) fail 'invalid recovery pin';; esac
    done
    [ "$old" != "$new" ] || fail 'candidate reused old pin'
}

disk_loss_router() {
    # The ordinary stock CLI uses the router guest's existing loopback relays.
    # It has an independent spool and never shares either serving worker's.
    bounded_marker replace-go 145
    disk_loss_pins
    recovery_spool=/data/recovery-spool
    mkdir "$recovery_spool"
    spool_empty "$recovery_spool"
    launch grow 4096 env FORGE_MIRROR_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$recovery_spool" \
        "$growth_tools/forge-service" quorum-replace "$config" 2 19104 "$old" "$new"
    complete grow 85 4096
    [ "$(wc -l <"$out/grow.out")" -eq 1 ] &&
        grep -Eq '^state=active generation=3 covered=[0-9]+ scanned=[0-9]+ verified=[0-9]+ logical_bytes=[0-9]+$' "$out/grow.out" ||
        fail 'unexpected replace receipt'
    spool_empty "$recovery_spool"
    printf 'DUAL_RECOVERY_SPOOL slot=11 boot=%s path=%s empty=1\n' "$boot" "$recovery_spool"
    printf 'DUAL_REPLACE_RESULT %s\n' "$(cat "$out/grow.out")"
}

disk_loss_probe() {
    name=$1 route=$2 rows=$3
    launch "$name" 16384 /host/client "$name" "$config" "$route"
    complete "$name" 33 16384
    [ ! -s "$out/$name.err" ] || growth_failed_job "$name" unexpected-stderr
    [ "$(wc -l <"$out/$name.out")" -eq "$rows" ] &&
        [ "$(tail -c 1 "$out/$name.out" | od -An -tx1 | tr -d ' ')" = 0a ] &&
        awk '/^DUAL_/ { exit 1 }' "$out/$name.out" || fail "invalid $name report"
}

disk_loss_unchanged() {
    snapshot_config "$1"
    cmp -s "$out/large-committed.bin" "$out/$1.bin" &&
        cmp -s "$out/large-committed.revision" "$out/$1.revision" ||
        fail 'catalog changed before replacement'
}

disk_loss_controller() {
    disk_loss_probe large-disk-loss "$out/large-committed.bin" 19
    disk_loss_unchanged large-disk-loss-cut
    report large-disk-loss
    printf 'DUAL_DISK_ABSENT owner=4 port=19104 revision=%s\n' "$rev"

    # This host marker follows the new guest's strict owner readiness. The
    # replacement gate follows the independent candidate probe instead.
    bounded_marker candidate-ready 55
    bounded_marker owner4-routes-ready 12
    disk_loss_probe large-disk-candidate "$out/large-committed.bin" 5
    disk_loss_unchanged large-disk-candidate-cut
    candidate_old=$(sed -n '2s/^"\([0-9a-f]*\)".*/\1/p' "$out/large-committed.pins")
    [ "${#candidate_old}" -eq 64 ] || fail 'missing owner 4 pin in retained placement'
    candidate_first=$(head -n 1 "$out/large-disk-candidate.out")
    candidate_prefix=$(printf '{"verb":"large-disk-candidate","op":"candidate","via":"owner4","port":19104,"old_pin":"%s","pin":"' "$candidate_old")
    candidate_suffix='","code":0}'
    candidate_new=${candidate_first#"$candidate_prefix"}
    candidate_new=${candidate_new%"$candidate_suffix"}
    [ "${#candidate_new}" -eq 64 ] && [ "$candidate_new" != "$candidate_old" ] ||
        fail 'candidate identity differs from retained placement or report'
    case "$candidate_new" in *[!0-9a-f]*) fail 'invalid observed candidate pin';; esac
    [ "$candidate_first" = "$candidate_prefix$candidate_new$candidate_suffix" ] ||
        fail 'invalid candidate identity receipt'
    report large-disk-candidate

    bounded_marker replace-done 145
    disk_loss_pins
    [ "$old" = "$candidate_old" ] && [ "$new" = "$candidate_new" ] ||
        fail 'replacement pins differ from verified candidate report'
    snapshot_config large-recovered
    next_revision=$(cat "$out/large-recovered.revision")
    [ "$next_revision" -gt "$rev" ] || fail 'replacement did not advance CONFIG'
    printf 'DUAL_RECOVERED_CONFIG revision=%s data=%s\n' "$next_revision" \
        "$(base64 <"$out/large-recovered.bin" | tr -d '\n')"
    status_check recovered-status active 3 4 "$next_revision"
    disk_loss_probe large-disk-recovered "$out/large-recovered.bin" 23
    recovered_first=$(head -n 1 "$out/large-disk-recovered.out")
    recovered_pins=$(printf '{"verb":"large-disk-recovered","op":"replacement","via":"owner4","port":19104,"old_pin":"%s","pin":"%s","code":0}' "$old" "$new")
    [ "$recovered_first" = "$recovered_pins" ] || fail 'recovered lineage differs from verified candidate'
    report large-disk-recovered
}

disk_loss_prepare() {
    [ "$slot" = 4 ] || fail "unexpected fresh disk-loss owner"
    timeout -k 1 15 env -i LC_ALL=C TMPDIR=/run "$DUAL_TOOLS_DIR/forge-service" \
        prepare-member --large /data/store >"$scratch/member-pin" || fail 'large candidate preparation failed'
    [ "$(wc -c <"$scratch/member-pin")" -eq 65 ] &&
        grep -Eq '^[0-9a-f]{64}$' "$scratch/member-pin" || fail 'invalid candidate pin'
    printf 'DUAL_CANDIDATE slot=4 boot=%s pin=%s\n' "$boot" "$(cat "$scratch/member-pin")"
    existing=1
}
