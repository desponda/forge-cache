#!/bin/sh
set -eu
fixture=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
schema=forge-pod-traffic-v1
time=0

event() {
    time=$((time + 1))
    printf '{"event":"%s","schema":"%s","t_us":%s%s}\n' "$1" "$schema" "$time" "$2"
}
attempt() {
    code=null
    case "$3" in deadline) code=4;; esac
    event attempt ",\"op\":\"$1\",\"index\":$2,\"outcome\":\"$3\",\"phase\":\"${4:-traffic}\",\"grpc_code\":$code,\"latency_us\":12"
}
write_begin() {
    hash=$(printf '%064d' "$1")
    event write_begin ",\"index\":$1,\"sha256\":\"$hash\""
}
ack() { event ack ",\"index\":$1,\"sha256\":\"$hash\",\"bytes\":131072"; }
seed_sweep() {
    attempt seed_read 0 ok
    attempt seed_read 16 ok
}
write_and_read() {
    seed_sweep
    write_begin "$1"
    attempt write "$1" "$2"
    ack "$1"
    attempt readback "$1" ok
    event readback ",\"index\":$1"
}
{
    event ready ',"first_write":1024,"max_writes":128,"port":19000,"seed_objects":32'
    write_and_read 1024 ok

    # The outage fence falls after the initial successful round.
    fence=$time
    seed_sweep
    write_begin 1025
    attempt write 1025 deadline
    event unacknowledged ",\"index\":1025,\"sha256\":\"$hash\",\"outcome\":\"deadline\""

    write_and_read 1026 ok
    write_and_read 1027 late
    event traffic_stopped ',"reason":"marker"'
    attempt connect null ok audit
    attempt audit_seed 0 ok audit
    attempt audit_seed 16 ok audit
    attempt audit_ack 1024 ok audit
    event summary ',"passed":true,"stop":"marker","writes_acknowledged":3,"writes_attempted":4,"writes_read_back_in_traffic":3,"writes_unacknowledged":1,"writes_verified_in_final_audit":3'
} >"$scratch/full"

check() {
    awk -v mode="$1" -v first=1024 -v fence="$2" -f "$fixture/ledger.awk" "$3"
}
reject() {
    if check "$@" >"$scratch/invalid.out" 2>"$scratch/invalid.err"; then
        printf 'Expected rejection of %s\n' "$*" >&2
        exit 1
    fi
}
line() { awk -v event="$1" -v item="$2" '$0 ~ event && $0 ~ ("\"index\":" item "[,}]") {print NR; exit}' "$scratch/full"; }

[ "$(check witness 0 "$scratch/full")" = 1026 ]
[ "$(check witness "$fence" "$scratch/full")" = 1026 ]
{
    printf '4,3,2,1\n'
    for item in 1024 1026 1027; do printf '%s,%064d\n' "$item" "$item"; done
} >"$scratch/expected"
check final "$fence" "$scratch/full" >"$scratch/actual"
cmp "$scratch/expected" "$scratch/actual"

# A clean run still needs a numeric fourth column. With 17 receipts the
# final audit must cover both batches, including the last single receipt.
time=0
{
    event ready ',"first_write":1024,"max_writes":128,"port":19000,"seed_objects":32'
    write_and_read 1024 ok
    all_ack_fence=$time
    item=1025
    while [ "$item" -le 1040 ]; do
        write_and_read "$item" ok
        item=$((item + 1))
    done
    event traffic_stopped ',"reason":"marker"'
    attempt connect null ok audit
    attempt audit_seed 0 ok audit
    attempt audit_seed 16 ok audit
    attempt audit_ack 1024 ok audit
    final_audit_line=$((time + 1))
    attempt audit_ack 1040 ok audit
    event summary ',"passed":true,"stop":"marker","writes_acknowledged":17,"writes_attempted":17,"writes_read_back_in_traffic":17,"writes_unacknowledged":0,"writes_verified_in_final_audit":17'
} >"$scratch/all-ack"
{
    printf '17,17,16,0\n'
    item=1024
    while [ "$item" -le 1040 ]; do
        printf '%s,%064d\n' "$item" "$item"
        item=$((item + 1))
    done
} >"$scratch/all-ack.expected"
check final "$all_ack_fence" "$scratch/all-ack" >"$scratch/actual"
cmp "$scratch/all-ack.expected" "$scratch/actual"

sed "${final_audit_line}d" "$scratch/all-ack" >"$scratch/no-final-audit-batch"
reject final "$all_ack_fence" "$scratch/no-final-audit-batch"
sed "${final_audit_line}s/1040/1039/" "$scratch/all-ack" >"$scratch/wrong-final-audit-index"
reject final "$all_ack_fence" "$scratch/wrong-final-audit-index"
sed 's/"writes_unacknowledged":0/"writes_unacknowledged":1/' "$scratch/all-ack" >"$scratch/wrong-zero-count"
reject final "$all_ack_fence" "$scratch/wrong-zero-count"

readback_rpc=$(line '"op":"readback"' 1026)
readback_event=$(line '"event":"readback"' 1026)
write_rpc=$(line '"op":"write"' 1026)
write_event=$(line '"event":"write_begin"' 1026)
ack_event=$(line '"event":"ack"' 1026)
audit_rpc=$(line '"op":"audit_ack"' 1024)

# A qualifying write and its seed sweep must start after the fence.
reject witness "$write_event" "$scratch/full"
reject witness "$((write_event - 2))" "$scratch/full"
# A late acknowledgement survives in the audit but cannot alone prove overlap.
reject witness "$readback_event" "$scratch/full"

head -n "$readback_rpc" "$scratch/full" >"$scratch/no-readback"
reject witness "$fence" "$scratch/no-readback"
sed "${readback_rpc}d" "$scratch/full" >"$scratch/no-raw-readback"
reject witness "$fence" "$scratch/no-raw-readback"
sed "${readback_rpc}s/\"outcome\":\"ok\"/\"outcome\":\"integrity\"/" "$scratch/full" >"$scratch/integrity-readback"
reject final "$fence" "$scratch/integrity-readback"
sed "${readback_rpc}s/\"outcome\":\"ok\"/\"outcome\":\"pressure\"/" "$scratch/full" >"$scratch/refused-readback"
reject final "$fence" "$scratch/refused-readback"
sed "${readback_rpc}s/\"index\":1026/\"index\":1024/" "$scratch/full" >"$scratch/wrong-readback"
reject final "$fence" "$scratch/wrong-readback"
sed "${readback_rpc}s/\"outcome\":\"ok\"/\"outcome\":\"ok\", \"outcome\":\"integrity\"/" "$scratch/full" >"$scratch/conflicting-outcomes"
reject final "$fence" "$scratch/conflicting-outcomes"
sed "${write_rpc}s/\"outcome\":\"ok\"/\"outcome\":\"deadline\"/" "$scratch/full" >"$scratch/failed-ack"
reject final "$fence" "$scratch/failed-ack"
sed "${ack_event}s/\"sha256\":\"0/\"sha256\":\"1/" "$scratch/full" >"$scratch/substituted"
reject final "$fence" "$scratch/substituted"
sed "${ack_event}p" "$scratch/full" >"$scratch/duplicate"
reject final "$fence" "$scratch/duplicate"
sed "${readback_event}s/\"t_us\":[0-9][0-9]*/\"t_us\":1/" "$scratch/full" >"$scratch/clock"
reject final "$fence" "$scratch/clock"

sed '$d' "$scratch/full" >"$scratch/no-summary"
reject final "$fence" "$scratch/no-summary"
sed "${audit_rpc}d" "$scratch/full" >"$scratch/no-audit"
reject final "$fence" "$scratch/no-audit"
sed "${audit_rpc}s/\"index\":1024/\"index\":1026/" "$scratch/full" >"$scratch/wrong-audit"
reject final "$fence" "$scratch/wrong-audit"
sed 's/"writes_verified_in_final_audit":3/"writes_verified_in_final_audit":2/' "$scratch/full" >"$scratch/lost-ack"
reject final "$fence" "$scratch/lost-ack"
late_write_rpc=$(line '"op":"write"' 1027)
sed "${late_write_rpc}s/\"grpc_code\":null/\"grpc_code\":4/" "$scratch/full" >"$scratch/late-error-code"
reject final "$fence" "$scratch/late-error-code"
late_readback_rpc=$(line '"op":"readback"' 1027)
late_readback_event=$(line '"event":"readback"' 1027)
sed -e "${late_readback_rpc}d" -e "${late_readback_event}d" \
    -e 's/"writes_read_back_in_traffic":3/"writes_read_back_in_traffic":2/' "$scratch/full" >"$scratch/late-audit-only"
check final "$fence" "$scratch/late-audit-only" >"$scratch/actual"
cmp "$scratch/expected" "$scratch/actual"
sed 's/"stop":"marker"/"stop":"time_cap"/' "$scratch/full" >"$scratch/late-stop"
reject final "$fence" "$scratch/late-stop"
# Exercise the controller's status guards with saved scalar views. kc is
# always a local fake in this test.
sed -n '/^container_snapshot() (/,/^placement() {/p' "$fixture/run.sh" | sed '$d' >"$scratch/status-guards"
(
    out=$scratch
    set -f
    fail() { printf '%s\n' "$*" >&2; exit 1; }
    kc() {
        case "$*" in
            *go-template*) printf '%s' "$pod_view";;
            *'-o json') printf '%s' '{}';;
            *) return 1;;
        esac
    }
    validate() { printf '%s\n' 'uid-old data-forge-owner3-0'; }
    . "$scratch/status-guards"
    binding() { printf '%s\n' 'data-forge-owner3-0 claim pv volume'; }

    container_a=containerd://$(printf '%064d' 1)
    container_b=containerd://$(printf '%064d' 2)
    initial="uid-old $container_a 0"
    pod_view=$initial
    old=$(identity forge-owner3-0 initial)
    same_containers precheck initial forge-owner3-0

    reject_status() {
        if ( "$@" ) >"$scratch/invalid.out" 2>"$scratch/invalid.err"; then
            printf 'Expected rejected container state: %s\n' "$*" >&2
            exit 1
        fi
    }
    pod_view="uid-old $container_a 1"
    reject_status container_snapshot forge-owner3-0 nonzero
    pod_view="uid-old $container_a"
    reject_status container_snapshot forge-owner3-0 missing
    pod_view="uid-old $container_b 0"
    reject_status same_containers container-changed initial forge-owner3-0
    pod_view="uid-new $container_b 0"
    reject_status identity forge-owner3-0 conflicting
    container_snapshot forge-owner3-0 replacement
    replaced "$old" 'uid-new data-forge-owner3-0 claim pv volume' forge-owner3-0 replacement
    reject_status replaced "$old" 'uid-new data-forge-owner3-0 new-claim pv volume' forge-owner3-0 replacement
    pod_view="uid-new $container_a 0"
    container_snapshot forge-owner3-0 reused
    reject_status replaced "$old" 'uid-new data-forge-owner3-0 claim pv volume' forge-owner3-0 reused
)
printf 'Foreground ledger and container status checks passed\n'
