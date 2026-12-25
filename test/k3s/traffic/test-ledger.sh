#!/bin/sh
set -eu
fixture=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
command -v guest-k3s >/dev/null || { printf 'guest-k3s must be on PATH\n' >&2; exit 1; }
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
schema=forge-pod-traffic-v1

# guest-load-v1 SHA-256 of the full 128 KiB payload. Word zero is the
# little-endian index, followed by 16383 little-endian mixed words.
fixture_hash() {
    case "$1" in
        1024) echo 463935080e6fac58b272167ebefe56f13551f59c3b96f4450e7d79d1db451aad;;
        1025) echo 677af1d06ac7f291064d996893b4fce34d14a401e01a2ebee3b563d5a9c8d761;;
        1026) echo e6c581569f69215f878b0f1b5209d8006c40b74f7bebb5677f0be54b29d9ad88;;
        1027) echo fb329fa7b53c154f81f35b7b491549138e838f2ddb5d7cc73fb10c0a5cc700d8;;
        1028) echo 5d3a8c09bd6a75f6b9dab65605341fa88ee25b47755a1a3ceec935b1fd1b7c34;;
        1029) echo 4f170e9072c592a8760f2ea793b027ad02686aa0312d3c364ca825c1029ec98b;;
        1030) echo e54956f8c61ba5a5508e455bd9a1a9663635b6d28f0183290ac2463029dd1f53;;
        1031) echo 5a655b72f63af1f580953d2f828a493b9d9cd39b8a867433465556c747ed47bb;;
        1032) echo 0db53be430a1a61adc916708b4b9e3498f8b1449697d91671e9743fb99b07ff3;;
        1033) echo dcecf72c962ebee7a93fe160a162d60a2e1f15551024e41b3894138ee7843045;;
        1034) echo e0927f82f9e52fa738fff2c1a969c825c8f7d3bbb9de1e01d79295293b8b1d0e;;
        1035) echo 52dab23c124f44fafbf04c97b027f0c517164d8e5bc43eadea89a24155dbf999;;
        1036) echo c4309b9aac684faea9539dcccecabb8a6da12b3bf3b3582253cebb5a4f2d0206;;
        1037) echo 0d27f6a0f4dce59d3ea39348370f651f977f3da257233d19536d7019815dc17a;;
        1038) echo 1bb595041684223e859df664ef2e7c205d3d79d357c6e50868a8d583e6fa54c4;;
        1039) echo 073d332a6242600cec1ae88223fc049c4fd2c62e9f0ea0e6fac02e2b1911a22b;;
        1040) echo dd33dda401057a8baa48683b1589a0a61809db2049dd92c850ddce315f40a138;;
        *) printf 'Missing fixture hash for index %s\n' "$1" >&2; return 1;;
    esac
}

event() {
    row=$((row + 1))
    time=$((time + 1))
    printf '{"event":"%s","schema":"%s","t_us":%s%s}\n' "$1" "$schema" "$time" "$2"
}
attempt() {
    code=null latency=12
    case "$3" in
        deadline) code=4 latency=1000000;;
        late) latency=1000012;;
    esac
    time=$((time + latency))
    event attempt ",\"op\":\"$1\",\"index\":$2,\"outcome\":\"$3\",\"phase\":\"${4:-traffic}\",\"grpc_code\":$code,\"latency_us\":$latency"
}
startup() {
    row=0 time=0
    attempt connect null ok startup
    seed_sweep startup seed_read
    event ready ',"first_write":1024,"max_writes":128,"port":19000,"seed_objects":32,"window_seconds":90'
}
seed_sweep() {
    attempt "$2" 0 ok "$1"
    attempt "$2" 16 ok "$1"
}
round() {
    time=$((time + 500000))
    if [ "${1:-}" = reconnect ]; then
        attempt connect null ok
    fi
    seed_sweep traffic seed_read
}
write_begin() {
    hash=$(fixture_hash "$1")
    event write_begin ",\"index\":$1,\"sha256\":\"$hash\""
}
write_and_read() {
    write_begin "$1"
    attempt write "$1" "$2"
    event ack ",\"index\":$1,\"sha256\":\"$hash\",\"bytes\":131072"
    attempt readback "$1" "$3"
    if [ "$3" = ok ]; then
        event readback ",\"index\":$1"
    fi
}
audit_start() {
    time=$((time + 500000))
    event traffic_stopped ',"reason":"marker"'
    attempt connect null ok audit
    seed_sweep audit audit_seed
    attempt audit_ack 1024 ok audit
}
timing() {
    sample=$2
    if [ "$1" = 0 ]; then sample=null; fi
    printf '{"count":%s,"p50_us":%s,"p95_us":%s,"p99_us":%s}' "$1" "$sample" "$sample" "$sample"
}
timings() {
    printf '{"ok":%s,"late":%s,"failed":%s}' "$(timing "$1" 12)" "$(timing "$2" 1000012)" "$(timing "$3" 1000000)"
}
summary() {
    # Each synthetic traffic round completed its seed sweep and began one write.
    fields=",\"passed\":true,\"stop\":\"marker\",\"failure\":null"
    fields="$fields,\"rounds\":$1,\"foreground_seed_sweeps\":$1,\"writes_attempted\":$1"
    fields="$fields,\"writes_acknowledged\":$2,\"writes_read_back_in_traffic\":$3,\"writes_unacknowledged\":$4"
    fields="$fields,\"writes_verified_in_final_audit\":$2,\"acknowledged_bytes\":$(($2 * 131072))"
    fields="$fields,\"outages\":$5,\"read_recoveries\":$6,\"outage_open_at_traffic_stop\":$7"
    event summary "$fields,\"traffic_rpc_latency\":$8"
}
mixed() {
    startup
    round
    write_and_read 1024 ok ok

    # The controller's fence is a line count, independent of t_us.
    fence=$row
    round
    write_begin 1025
    attempt write 1025 deadline
    outage_start=$time
    event unacknowledged ",\"index\":1025,\"sha256\":\"$hash\",\"outcome\":\"deadline\""

    round reconnect
    event read_recovered ",\"outage_us\":$((time - outage_start)),\"number\":1"
    write_and_read 1026 ok ok
    round
    write_and_read 1027 late "$1"
    audit_start

    reads=3 read_failures=0 outages=1 outage_open=false
    if [ "$1" = deadline ]; then
        reads=2 read_failures=1 outages=2 outage_open=true
    fi
    summary 4 3 "$reads" 1 "$outages" 1 "$outage_open" \
        "{\"connect\":$(timings 1 0 0),\"seed_read\":$(timings 8 0 0),\"write\":$(timings 2 1 1),\"readback\":$(timings "$reads" 0 "$read_failures")}"
}
mixed ok >"$scratch/full"
mixed deadline >"$scratch/late-audit-only"

check() {
    guest-k3s traffic "$1" 1024 "$2" <"$3"
}
reject() {
    if check "$@" >"$scratch/invalid.out" 2>"$scratch/invalid.err"; then
        printf 'Expected rejection of %s\n' "$*" >&2
        exit 1
    fi
    [ ! -s "$scratch/invalid.out" ]
}
line() {
    grep -nF "$1" "$scratch/full" | grep -E "\"index\":$2[,}]" | sed -n '1s/:.*//p'
}

[ "$(check witness 0 "$scratch/full")" = 1026 ]
[ "$(check witness "$fence" "$scratch/full")" = 1026 ]
{
    printf '4,3,2,1\n'
    for item in 1024 1026 1027; do printf '%s,%s\n' "$item" "$(fixture_hash "$item")"; done
} >"$scratch/expected"
check final "$fence" "$scratch/full" >"$scratch/actual"
cmp "$scratch/expected" "$scratch/actual"

# Retain the underlying event stream and forge one summary field at a time.
for counter in rounds foreground_seed_sweeps acknowledged_bytes outages read_recoveries; do
    sed "\$s/\"$counter\":[0-9][0-9]*/\"$counter\":0/" "$scratch/full" >"$scratch/wrong-counter"
    reject final "$fence" "$scratch/wrong-counter"
    sed "\$s/,\"$counter\":[0-9][0-9]*//" "$scratch/full" >"$scratch/missing-counter"
    reject final "$fence" "$scratch/missing-counter"
done
sed '$s/"outage_open_at_traffic_stop":false/"outage_open_at_traffic_stop":true/' \
    "$scratch/full" >"$scratch/wrong-outage-state"
reject final "$fence" "$scratch/wrong-outage-state"
sed '$s/,"outage_open_at_traffic_stop":false//' "$scratch/full" >"$scratch/missing-outage-state"
reject final "$fence" "$scratch/missing-outage-state"
sed '$s/,"failure":null//' "$scratch/full" >"$scratch/missing-failure"
reject final "$fence" "$scratch/missing-failure"
sed '$s/"write":{"ok":{"count":2/"write":{"ok":{"count":3/' "$scratch/full" >"$scratch/wrong-rpc-count"
reject final "$fence" "$scratch/wrong-rpc-count"
sed '$s/"write":{"ok":{"count":2,/"write":{"ok":{/' "$scratch/full" >"$scratch/missing-rpc-count"
reject final "$fence" "$scratch/missing-rpc-count"

# The last audit batch contains one receipt. The clean summary has zero
# unacknowledged writes, including the fourth column of the CSV header.
{
    startup
    round
    write_and_read 1024 ok ok
    all_ack_fence=$row
    item=1025
    while [ "$item" -le 1040 ]; do
        round
        write_and_read "$item" ok ok
        item=$((item + 1))
    done
    audit_start
    final_audit_line=$((row + 1))
    attempt audit_ack 1040 ok audit
    summary 17 17 17 0 0 0 false \
        "{\"connect\":$(timings 0 0 0),\"seed_read\":$(timings 34 0 0),\"write\":$(timings 17 0 0),\"readback\":$(timings 17 0 0)}"
} >"$scratch/all-ack"
{
    printf '17,17,16,0\n'
    item=1024
    while [ "$item" -le 1040 ]; do
        printf '%s,%s\n' "$item" "$(fixture_hash "$item")"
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

head -n "$readback_event" "$scratch/full" >"$scratch/complete-witness"
[ "$(check witness "$fence" "$scratch/complete-witness")" = 1026 ]
head -n "$readback_rpc" "$scratch/full" >"$scratch/no-readback"
reject witness "$fence" "$scratch/no-readback"
sed "${readback_rpc}d" "$scratch/full" >"$scratch/no-raw-readback"
reject witness "$fence" "$scratch/no-raw-readback"
sed "${readback_rpc}s/\"outcome\":\"ok\"/\"outcome\":\"integrity\"/" "$scratch/full" >"$scratch/integrity-readback"
reject final "$fence" "$scratch/integrity-readback"
sed -e "${readback_rpc}s/\"outcome\":\"ok\"/\"outcome\":\"pressure\"/" \
    -e "${readback_rpc}s/\"grpc_code\":null/\"grpc_code\":8/" "$scratch/full" >"$scratch/refused-readback"
reject final "$fence" "$scratch/refused-readback"
sed "${readback_rpc}s/\"index\":1026/\"index\":1024/" "$scratch/full" >"$scratch/wrong-readback"
reject final "$fence" "$scratch/wrong-readback"
sed "${readback_rpc}s/\"outcome\":\"ok\"/\"outcome\":\"ok\",\"outcome\":\"integrity\"/" "$scratch/full" >"$scratch/conflicting-outcomes"
reject final "$fence" "$scratch/conflicting-outcomes"
sed -e "${write_rpc}s/\"outcome\":\"ok\"/\"outcome\":\"deadline\"/" \
    -e "${write_rpc}s/\"grpc_code\":null/\"grpc_code\":4/" "$scratch/full" >"$scratch/failed-ack"
reject final "$fence" "$scratch/failed-ack"
real_hash=$(fixture_hash 1026)
other_hash=$(fixture_hash 1025)
sed "${ack_event}s/$real_hash/$other_hash/" "$scratch/full" >"$scratch/substituted"
reject final "$fence" "$scratch/substituted"
# The dispatch and acknowledgement still agree, but identify another blob.
sed -e "${write_event}s/$real_hash/$other_hash/" -e "${ack_event}s/$real_hash/$other_hash/" \
    "$scratch/full" >"$scratch/consistent-substitution"
reject final "$fence" "$scratch/consistent-substitution"
reject witness "$fence" "$scratch/consistent-substitution"

sed "${readback_rpc}s/,\"schema\"/\"schema\"/" "$scratch/full" >"$scratch/malformed-json"
reject final "$fence" "$scratch/malformed-json"
sed "${readback_rpc}s/\"index\":1026/\"index\":1026,\"index\":1026/" "$scratch/full" >"$scratch/duplicate-key"
reject final "$fence" "$scratch/duplicate-key"
sed '$s/"count":1,/"count":1,"count":1,/' "$scratch/full" >"$scratch/duplicate-nested-key"
reject final "$fence" "$scratch/duplicate-nested-key"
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
