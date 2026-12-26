#!/bin/sh
# Synthetic controller records, including authenticated ledger fixtures.
set -eu
umask 077
here=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-live-repair-test.XXXXXXXX")
trap 'rm -r -- "$tmp"' EXIT
. "$here/large/live-repair.sh"
. "$here/../../debt.sh"

fail() { printf '%s\n' "$*" >&2; exit 1; }
report() { printf 'DUAL_REPORT %s\n' "$1"; cat "$out/$1.out"; printf 'DUAL_REPORT_END %s\n' "$1"; }
pin=$(printf '%064d' 1)
rpc() {
    case "$4" in
        action) sha=4e10cc9b54fad6b29bfb0b83360678707ece8874087bc062b7ea6a2259caa7a0; size=89 ;;
        file) sha=34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3; size=16777253 ;;
        sidecar) sha=0f937a9a7eac7bb4c14fe618262e0dae1ad285ac512ab097fd206cad6270231a; size=97 ;;
        repair) sha=d2c8f26704626120a51e1ed82fbe08a10682198cf2d69412d88e08cde7758afc; size=16777253 ;;
    esac
    case "$3" in
        a) peer_pin=null; port=43001 ;;
        b) peer_pin=null; port=43002 ;;
        *) peer_pin="\"$pin\""; port=43003 ;;
    esac
    if [ "$2" = prove-pin ]; then port=null; fi
    printf '{"event":"rpc","phase":"%s","op":"%s","via":"%s","key":"%s","sha256":"%s","size":%s,"pin":%s,"attempt":%s,"source_port":%s,"result":"%s"}\n' \
        "$1" "$2" "$3" "$4" "$sha" "$size" "$peer_pin" "${5:-1}" "$port" "${6:-verified}"
}
gate() { printf '{"event":"gate","name":"%s"}\n' "$1"; }
action_pair() {
    rpc "$1" get_action "$2" action
    rpc "$1" get_action "$3" action
}
{
    action_pair warm a b
    for round in 1 2 3; do
        for via in a b; do rpc warm read "$via" file; done
    done
    for via in a b; do rpc warm read "$via" sidecar; done
    gate read-prefixes
} >"$tmp/warm"
{
    for via in a b; do rpc cut read "$via" file; done
    action_pair degraded b a
    for blob in file sidecar; do
        for via in a b; do rpc degraded read "$via" "$blob"; done
    done
    rpc before-write missing owner5 repair
    rpc before-write missing owner6 repair
    rpc degraded write a repair
    rpc after-write read owner5 repair 1 transport
    rpc after-write read b repair
    rpc after-write read owner6 repair
    rpc after-write read owner5 repair 2
    gate degraded-ack
} >"$tmp/degraded"
{
    rpc repaired prove-pin owner4 repair
    for blob in file sidecar repair; do rpc repaired read owner4 "$blob"; done
    action_pair repaired a b
    for blob in file sidecar; do
        for via in a b; do rpc repaired read "$via" "$blob"; done
    done
    rpc repaired read a repair
    gate verified
} >"$tmp/final"

out=$tmp/reports
mkdir "$out"
repair_sample=$out/sample repair_prefix=$out/prefix repair_lines=0
: >"$repair_prefix"
cp "$tmp/warm" "$repair_sample"
repair_report 1 large-repair-warm >"$out/warm"
cat "$tmp/warm" "$tmp/degraded" >"$repair_sample"
repair_report 2 large-repair-degraded >"$out/degraded"
cat "$tmp/final" >>"$repair_sample"
repair_report 3 large-repair-final >"$out/final"
for phase in warm degraded final; do
    cmp "$tmp/$phase" "$out/large-repair-$phase.out"
    grep -Fxq "DUAL_REPORT_END large-repair-$phase" "$out/$phase"
done

reject_report() (
    repair_prefix=$out/test-prefix
    cp "$tmp/warm" "$repair_prefix"
    repair_lines=$(wc -l <"$repair_prefix")
    repair_report 2 large-repair-degraded
)
for change in '1s/"source_port":43001/"source_port":44001/' \
        '/"phase":"cut"/s/"source_port":43001/"source_port":44001/' \
        '/"attempt":2/s/"attempt":2/"attempt":1/' 's/"result":"transport"/"result":"deadline"/' \
        '/"name":"degraded-ack"/d' 's/"op":"write"/"op":"read"/'; do
    cat "$tmp/warm" "$tmp/degraded" | sed "$change" >"$repair_sample"
    if reject_report >"$out/rejected" 2>"$out/error"; then fail "accepted invalid witness $change"; fi
    [ ! -s "$out/rejected" ] || fail 'published an invalid witness'
done

# Keep each earlier report byte-for-byte when mutating one action pair.
reject_action_report() (
    stage=$1 phase=$2 reason=$3
    repair_prefix=$out/action-prefix
    : >"$repair_prefix"
    if [ "$stage" -ge 2 ]; then cat "$tmp/warm" >>"$repair_prefix"; fi
    if [ "$stage" -ge 3 ]; then cat "$tmp/degraded" >>"$repair_prefix"; fi
    repair_lines=$(wc -l <"$repair_prefix")
    cat "$repair_prefix" "$tmp/changed" >"$repair_sample"
    if (repair_report "$stage" "action-$phase") >"$out/rejected" 2>"$out/error"; then
        fail "accepted invalid $phase action evidence ($reason)"
    fi
    grep -Fxq "invalid action-$phase client records" "$out/error"
    [ ! -s "$out/rejected" ] && [ ! -e "$out/action-$phase.out" ] ||
        fail 'published invalid action evidence'
)
for spec in '1 warm' '2 degraded' '3 final'; do
    set -- $spec
    for change in '/"op":"get_action".*"via":"a"/d' \
            '/"op":"get_action"/s/"via":"b"/"via":"a"/' \
            '/"op":"get_action"/s/"op":"get_action"/"op":"read"/' \
            '/"op":"get_action"/s/"size":89/"size":90/' \
            '/"op":"get_action"/s/4e10cc9b/5e10cc9b/' \
            '/"op":"get_action"/s/"result":"verified"/"result":"transport"/' \
            '/"op":"get_action"/s/"attempt":1/"attempt":2/' \
            '/"op":"get_action"/s/"source_port":43001/"source_port":44001/'; do
        sed "$change" "$tmp/$2" >"$tmp/changed"
        reject_action_report "$1" "$2" "$change"
    done
done

# These permutations preserve all rows and individual counts.
move_after() {
    awk -v from="$1" -v after="$2" '
        NR == from { held = $0; next }
        { print }
        NR == after { print held }
    ' "$tmp/$3" >"$tmp/changed"
}
move_after 1 3 warm
reject_action_report 1 warm 'file read before both action lookups'
move_after 2 3 degraded
reject_action_report 2 degraded 'action lookup before both cut reads completed'
move_after 4 5 degraded
reject_action_report 2 degraded 'file read before both action lookups'
{
    head -n 2 "$tmp/degraded"
    grep -F '"op":"write"' "$tmp/degraded"
    tail -n +3 "$tmp/degraded" | grep -Fv '"op":"write"'
} >"$tmp/changed"
reject_action_report 2 degraded 'write before both action lookups'
sed '/"op":"get_action"/s/"phase":"degraded"/"phase":"cut"/' "$tmp/degraded" >"$tmp/changed"
reject_action_report 2 degraded 'action lookup in cut phase'
move_after 4 5 final
reject_action_report 3 final 'action lookup before direct proof completed'
move_after 6 7 final
reject_action_report 3 final 'routed read before both action lookups'

# etcdctl stub echoes a bounded historical cut in the existing envelope.
# The controller computes and compares the real record seals.
base=$(printf '%064d' 3)
endpoints=http://127.0.0.1:19201
ledger_launch() {
    job=$1
    case "$job" in
        *-queue) source_rows=$repair_evidence/queue.expected; count=$(wc -l <"$source_rows" | tr -d ' ');;
        *-receipts) source_rows=$repair_evidence/blob.expected; count=5 ;;
        *) fail 'unexpected ledger command' ;;
    esac
    {
        printf '{"header":{"revision":31},"kvs":['
        comma=
        while read -r key value; do
            if [ "${bad_ticket:-}" = 1 ] && [ -n "$comma" ]; then value=AAAA; fi
            row_revision=20
            if [ "${rewrite_receipt:-}" = 1 ] && [ "$count" = 5 ]; then row_revision=21; fi
            printf '%s{"key":"%s","create_revision":%s,"mod_revision":%s,"version":1,"value":"%s"}' \
                "$comma" "$key" "$row_revision" "$row_revision" "$value"
            comma=,
        done <"$source_rows"
        if [ "$count" = 5 ]; then
            for key in A B C D; do
                printf ',{"key":"%s","create_revision":2,"mod_revision":2,"version":1,"value":"AA=="}' "$key"
            done
        fi
        printf '],"count":%s}\n' "$count"
    } >"$out/$job.out"
}
launch() { ledger_launch "$@"; }
complete() { [ -f "$out/$1.out" ] || fail 'missing synthetic job'; }
mark() { printf '%s\n' "$*"; }
repair_check_ticket pending 1 >"$out/pending.audit"
repair_check_ticket cleared 0 >"$out/cleared.audit"
grep -Fq 'verified=1 receipts=5 ledger_revision=31' "$out/pending.audit"
grep -Fq 'verified=0 receipts=5 ledger_revision=31' "$out/cleared.audit"
if (bad_ticket=1 repair_check_ticket forged 1) >"$out/forged.audit" 2>"$out/forged.error"; then
    fail 'accepted wrong sealed ticket'
fi
[ ! -s "$out/forged.audit" ] || fail 'published forged ticket proof'
if (rewrite_receipt=1 repair_check_ticket rewritten 0) >"$out/rewritten.audit" 2>"$out/rewritten.error"; then
    fail 'accepted rewritten upload receipt'
fi
[ ! -s "$out/rewritten.audit" ] || fail 'published rewritten receipt proof'
printf 'live-repair controller gates and sealed ledger fixtures passed\n'

# Drive the full controller with a fake executable. Each explicit marker
# advances its output, so no host paths, races, or real sleeps are needed.
cat >"$tmp/client" <<'CLIENT'
#!/bin/sh
set -eu
if [ "$1" = failed ]; then
    cat "$2/final"
    exit 23
fi
if [ "$1" = bad-pin ]; then
    sed '/"op":"prove-pin"/s/"pin":"[0-9a-f]*"/"pin":null/' "$2/final"
    exit 0
fi
if [ "$1" = short ]; then
    sed '/"name":"verified"/d' "$2/final"
    exit 0
fi
cat "$2/$1"
CLIENT
chmod 0700 "$tmp/client"

exercise_controller() (
    scenario=$1 out=$tmp/control-$1 rev=17 deadline=240
    mkdir "$out"
    config=$out/bootstrap
    printf 'original bootstrap\n' >"$config"
    hash() { printf '%s\n' "$base"; }
    seconds() { printf '10\n'; }
    running() { [ "$1" = large-live-repair ]; }
    snapshot_config() {
        printf 'original placement\n' >"$out/$1.bin"
        printf '%s\n' "$rev" >"$out/$1.revision"
        if [ "$scenario:$1" = changed-cut:large-debt-cut ]; then
            printf 'alternate placement\n' >"$out/$1.bin"
        fi
    }
    catalog() {
        pending=0
        if [ "$1" = large-debt-status ]; then pending=1; fi
        printf '{"aborts":0,"acks":2,"actions":1,"destination":null,"generation":2,"groups":[[19101,19102,19103],[19104,19105,19106]],"objects":5,"repairs":%s,"revision":%s,"state":"active","weight":null,"worker_revision":null}\n' \
            "$pending" "$rev" >"$out/$1.out"
    }
    launch() {
        if [ "$1" = large-live-repair ]; then
            [ "$3:$4:$5:$6" = "/host/client:large-live-repair:$config:$out/large-committed.bin" ] ||
                fail 'wrong controller probe invocation'
            "$tmp/client" warm "$tmp" >"$repair_raw"
            : >"$out/$1.err"
        else
            ledger_launch "$@"
        fi
    }
    complete() {
        [ -f "$out/$1.out" ] || fail 'missing synthetic job'
        if [ "$1" = large-live-repair ]; then
            [ "$client_status" -eq 0 ] || fail "client exited $client_status"
        fi
    }
    repair_marker_seen() {
        [ -f "$out/$1" ] || [ "$scenario:$1" = stale-cut:owner4-cut ]
    }
    bounded_marker() { [ -f "$out/$1" ] || fail "missing marker $1"; }
    report() {
        printf 'DUAL_REPORT %s\n' "$1"
        case "$1" in
            large-repair-warm)
                touch "$out/owner4-cut" "$out/owner4-routes-closed"
                "$tmp/client" degraded "$tmp" >>"$repair_raw"
                ;;
            large-debt-status)
                touch "$out/owner4-rejoined" "$out/owner4-routes-ready"
                ;;
            large-repaired-status)
                : >"$out/owner4-repair-complete"
                client_status=0
                client_output=final
                case "$scenario" in
                    process-error) client_output=failed ;;
                    short-report) client_output=short ;;
                    malformed-pin) client_output=bad-pin ;;
                esac
                "$tmp/client" "$client_output" "$tmp" >>"$repair_raw" || client_status=$?
                ;;
        esac
    }
    if [ "$scenario" = wrong-ticket ]; then bad_ticket=1; fi
    snapshot_config large-committed
    live_repair_controller
)

exercise_controller clean >"$tmp/controller-clean"
[ "$(grep -c '^DUAL_REPORT ' "$tmp/controller-clean")" -eq 5 ]
check_stop() {
    if exercise_controller "$1" >"$tmp/controller-$1.log" 2>"$tmp/controller-$1.err"; then
        fail "controller accepted $1"
    fi
    grep -Fq "$2" "$tmp/controller-$1.err"
    ! grep -Fxq "DUAL_REPORT $3" "$tmp/controller-$1.log" || fail "controller published $3 after $1"
}
check_stop stale-cut 'stale owner4-cut' large-repair-warm
check_stop changed-cut 'repair changed CONFIG or bootstrap' large-debt-status
check_stop wrong-ticket 'wrong sealed repair count or ticket' large-debt-status
check_stop process-error 'client exited 23' large-repair-final
check_stop malformed-pin 'invalid large-repair-final client records' large-repair-final
check_stop short-report 'invalid large-repair-final client records' large-repair-final
printf 'live-repair full controller gate refusals passed\n'
