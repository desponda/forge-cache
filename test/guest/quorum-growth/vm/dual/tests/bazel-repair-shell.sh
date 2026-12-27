#!/bin/sh
# Exercise the controller against synthetic Bazel receipts, staged RPC
# progress and bounded etcd range replies. Never touch /host or start a VM.
set -efu
umask 077
here=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-bazel-repair-shell.XXXXXXXX")
trap 'rm -r -- "$tmp"' EXIT
. "$here/../../debt.sh"
. "$here/large/live-repair.sh"
. "$here/large/bazel-live-repair.sh"

fail() { printf '%s\n' "$*" >&2; exit 1; }
boot=11111111-2222-3333-4444-555555555555
base=$(printf '%064d' 3)
pin=$(printf '%064d' 4)
file=34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3
repair=d2c8f26704626120a51e1ed82fbe08a10682198cf2d69412d88e08cde7758afc
growth_tools=$tmp/tools
endpoints=http://127.0.0.1:19201
receipt_revision=8
publication=12
rev=10

rpc() {
    case "$4" in
        file) digest=$file size=16777253 ;;
        repair) digest=$repair size=16777253 ;;
        sidecar) digest=0f937a9a7eac7bb4c14fe618262e0dae1ad285ac512ab097fd206cad6270231a size=97 ;;
        action) digest=4e10cc9b54fad6b29bfb0b83360678707ece8874087bc062b7ea6a2259caa7a0 size=89 ;;
        *) fail 'bad fixture digest' ;;
    esac
    case "$3" in a) peer=null port=43001 ;; b) peer=null port=43002 ;; *) peer=\"$pin\" port=43003 ;; esac
    if [ "$2" = prove-pin ]; then port=null; fi
    printf '{"event":"rpc","phase":"%s","op":"%s","via":"%s","key":"%s","sha256":"%s","size":%s,"pin":%s,"attempt":1,"source_port":%s,"result":"verified"}\n' \
        "$1" "$2" "$3" "$4" "$digest" "$size" "$peer" "$port"
}
pair() { rpc "$1" "$2" a "$3"; rpc "$1" "$2" b "$3"; }
gate() { printf '{"event":"gate","name":"%s"}\n' "$1"; }
{
    pair warm get_action action
    for _ in 1 2 3; do pair warm read file; done
    pair warm read sidecar
    gate read-prefixes
} >"$tmp/warm"
{
    pair cut read file
    pair degraded get_action action
    pair degraded read file
    pair degraded read sidecar
    rpc before-write missing owner5 repair
    rpc before-write missing owner6 repair
    rpc degraded write a repair
    rpc after-write read owner5 repair
    rpc after-write read owner6 repair
    rpc after-write read b repair
    gate degraded-ack
} >"$tmp/degraded"
{
    rpc repaired prove-pin owner4 repair
    for key in file sidecar repair; do rpc repaired read owner4 "$key"; done
    pair repaired get_action action
    pair repaired read file
    pair repaired read sidecar
    rpc repaired read a repair
    gate verified
} >"$tmp/final"

bazel_repair_selector() {
    bazel_binary_sha=$(printf '%064d' 1)
    bazel_rootfs_sha=$(printf '%064d' 2)
}
bazel_receipt() {
    printf 'DUAL_BAZEL stage=%s boot=%s' "$1" "$boot"
    ledger_rev=$receipt_revision generation=2 placement=$rev hit=1
    case "$1" in
        prepare) printf ' bazel_sha=%s rootfs_sha=%s\n' "$bazel_binary_sha" "$bazel_rootfs_sha"; return ;;
        preflight) endpoint=none ledger_rev=none generation=none placement=none hit=0 ;;
        seed) endpoint=203.0.113.11:19000 hit=0 ;;
        warm|repaired) endpoint=203.0.113.12:19000 ;;
        outage) endpoint=203.0.113.11:19000
            repair_marker_seen owner4-cut && repair_marker_seen owner4-routes-closed ||
                fail 'outage hit preceded the cut'
            for marker in owner4-rejoined owner4-routes-ready owner4-repair-complete; do
                ! repair_marker_seen "$marker" || fail "restore marker $marker preceded outage hit"
            done
            [ "$scenario" != stale-hit ] || ledger_rev=9 ;;
        *) fail 'unknown probe fixture stage' ;;
    esac
    printf ' endpoint=%s hits=%s local=%s sha256=%s size=16777253 generation=%s placement_revision=%s receipt_revision=%s free_with_base_kib=361560 free_kib=378120 elapsed_seconds=6\n' \
        "$endpoint" "$hit" "$((1-hit))" "$file" "$generation" "$placement" "$ledger_rev"
}

# Model the same active cut holding one sealed ticket and one new immutable
# receipt. Base the output on simulated time, not the controller's expected
# row files. Clearing the debt must keep the original receipt revision.
ledger_reply() {
    ledger_revision=$publication
    pending=1
    if [ -f "$out/owner4-rejoined" ]; then pending=0; ledger_revision=$((publication+1)); fi
    case "$scenario:$1" in second-ticket:bazel-outage-debt-queue) pending=2 ;; esac
    case "$1" in
        *-queue)
            printf '{"header":{"revision":%s},"kvs":[' "$ledger_revision"
            debt_count=$(debt_expect_pair 2f666f7267652f76312f64656274 "$(printf '%016x' "$pending")" "$fixture_ledger")
            kv "$debt_count" 2 "$ledger_revision" "$ledger_revision"
            if [ "$pending" -gt 0 ]; then
                debt_key=$(debt_expect_pair "2f666f7267652f76312f642f${repair}0000000001000025" "$base" "$fixture_ledger")
                printf ','; kv "$debt_key" "$publication" "$publication" 1
            fi
            if [ "$pending" = 2 ]; then printf ','; kv "QQ== AA==" "$publication" "$publication" 1; fi
            printf '],"count":%s}\n' "$((pending+1))" ;;
        *-receipts)
            [ "${2##*--rev=}" = "$ledger_revision" ] || fail 'receipt read did not use the queue cut'
            receipt_count=$((seed_objects+1))
            row_revision=$publication
            if [ "$scenario:$1" = rewritten-receipt:live-repaired-receipts ]; then row_revision=$ledger_revision; fi
            receipt=$(debt_expect_pair "2f666f7267652f76312f622f${repair}0000000001000025" "$base" "$fixture_ledger")
            printf '{"header":{"revision":%s},"kvs":[' "$ledger_revision"
            kv "$receipt" "$row_revision" "$row_revision" 1
            for key in QQ Qg Qw RA RQ Rg; do
                [ "$receipt_count" -gt 1 ] || break
                printf ','; kv "$key== AA==" 2 2 1
                receipt_count=$((receipt_count-1))
            done
            printf '],"count":%s}\n' "$((seed_objects+1))" ;;
        *) fail 'unknown ledger command' ;;
    esac
}
kv() {
    printf '{"key":"%s","value":"%s","create_revision":%s,"mod_revision":%s,"version":%s}' \
        "${1%% *}" "${1#* }" "$2" "$3" "$4"
}

exercise() (
    scenario=$1 seed_objects=$2 deadline=950 out=$tmp/$1-$2
    mkdir "$out" "$out/fixture-ledger"
    fixture_ledger=$out/fixture-ledger
    config=$out/bootstrap
    printf 'initial bootstrap\n' >"$config"
    hash() { printf '%s\n' "$base"; }
    seconds() { printf '10\n'; }
    running() { [ "$1" = large-live-repair ]; }
    repair_marker_seen() { [ -f "$out/$1" ]; }
    bounded_marker() { repair_marker_seen "$1" || fail "missing marker $1"; }
    snapshot_config() {
        printf 'committed generation 2\n' >"$out/$1.bin"
        printf '%s\n' "$rev" >"$out/$1.revision"
    }
    launch() {
        job=$1
        : >"$out/$job.err"
        case "$job" in
            large-live-repair)
                [ "$3:$4:$5:$6" = "/host/client:large-bazel-live-repair:$config:$out/large-committed.bin" ] ||
                    fail 'wrong held-client invocation'
                cp "$tmp/warm" "$repair_raw" ;;
            *-queue|*-receipts) ledger_reply "$job" "$*" >"$out/$job.out" ;;
            bazel-*)
                shift 2
                [ "$1:$2:$3:$5:$6:$7:$8" = "timeout:-k:2:env:DUAL_TOOLS_DIR=$growth_tools:sh:/host/bazel-hit.sh" ] ||
                    fail 'wrong Bazel probe invocation'
                [ "$job" = "bazel-$9" ] || fail 'wrong Bazel probe stage'
                bazel_receipt "$9" >"$out/$job.out" ;;
            *) fail 'unknown fixture job' ;;
        esac
    }
    complete() {
        [ -s "$out/$1.out" ] || fail 'missing fixture output'
        if [ "$scenario:$1" = early-restore:bazel-outage ]; then
            # The hit completed successfully, but readiness appeared before
            # the controller could authorize rejoin. Keep the ledger fixed
            # so only the post-probe marker fence can catch the violation.
            touch "$out/owner4-routes-ready"
        fi
    }
    catalog() {
        objects=$seed_objects pending=0
        case "$1" in
            large-debt-status|bazel-outage-status) objects=$((objects+1)); pending=1 ;;
            large-repair-poll-*|bazel-repaired-status) objects=$((objects+1)) ;;
        esac
        if [ "$scenario:$1" = extra-object:large-debt-status ]; then objects=$((objects+1)); fi
        printf '{"aborts":0,"acks":2,"actions":2,"destination":null,"generation":2,"groups":[[19101,19102,19103],[19104,19105,19106]],"objects":%s,"repairs":%s,"revision":%s,"state":"active","weight":null,"worker_revision":null}\n' \
            "$objects" "$pending" "$rev" >"$out/$1.out"
    }
    mark() { printf '%s\n' "$*"; }
    report() {
        printf 'DUAL_REPORT %s\n' "$1"
        case "$1" in
            large-repair-warm)
                touch "$out/owner4-cut" "$out/owner4-routes-closed"
                cat "$tmp/degraded" >>"$repair_raw" ;;
            large-debt-status) touch "$out/owner4-rejoined" "$out/owner4-routes-ready" ;;
            large-repaired-status)
                touch "$out/owner4-repair-complete"
                cat "$tmp/final" >>"$repair_raw" ;;
        esac
    }
    snapshot_config large-committed
    bazel_live_repair_controller
)

for seed in 4 5 6; do
    exercise clean "$seed" >"$tmp/clean-$seed.log"
    awk -v receipts="$((seed+1))" '
        /^DUAL_BAZEL stage=/ { split($2, f, "="); print f[2]; next }
        /^DUAL_BAZEL_CATALOG / { print "catalog"; next }
        /^DUAL_REPORT / { print $2; next }
        /^live_repair_debt / {
            if ($3 != "receipts=" receipts) exit 1
            print $2
        }
    ' "$tmp/clean-$seed.log" >"$tmp/actual"
    printf '%s\n' prepare preflight seed catalog warm large-repair-warm large-repair-degraded \
        verified=1 outage verified=1 large-debt-status verified=0 large-repaired-status \
        large-repair-final repaired >"$tmp/expected"
    cmp "$tmp/expected" "$tmp/actual"
done

reject() {
    if exercise "$1" 6 >"$tmp/bad.log" 2>"$tmp/bad.err"; then fail "accepted $1"; fi
    grep -Fq "$2" "$tmp/bad.err"
    ! grep -Fxq "DUAL_REPORT $3" "$tmp/bad.log" || fail "published $3 after $1"
}
reject early-restore 'outage changed before rejoin authorization' large-debt-status
[ "$(grep -c '^DUAL_BAZEL stage=outage ' "$tmp/bad.log")" -eq 1 ] ||
    fail 'early restore fixture did not emit the successful outage receipt'
reject stale-hit 'Bazel artifact receipt changed' large-debt-status
reject second-ticket 'wrong sealed repair count or ticket' large-debt-status
reject extra-object 'wrong Bazel repair status, catalog counters or placement' large-debt-status
reject rewritten-receipt 'wrong sealed immutable upload receipt' large-repaired-status
printf 'Bazel repair controller progress and refusal fixtures passed\n'
