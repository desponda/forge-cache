#!/bin/sh
# Opt-in control guest driver. See README.md before running.
set -efu

fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
[ "$#" = 1 ] || fail 'Usage: sh test/k3s/traffic/run.sh ABS_NEW_EVIDENCE'
out=$1
case "$out" in /*) ;; *) fail 'Evidence path must be absolute';; esac
[ ! -e "$out" ] && [ ! -L "$out" ] || fail 'Evidence path must be new'
IFS= read -r cmdline </proc/cmdline
control=0
guests=0
for arg in $cmdline; do
    case "$arg" in
        forgeid=1) control=$((control + 1));;
        nodes=4) guests=$((guests + 1));;
        forgeid=*|nodes=*) fail 'Unexpected lab boot marker';;
    esac
done
[ "$control:$guests" = 1:1 ] || fail 'Requires the disposable four-guest control VM'
config=/etc/rancher/k3s/k3s.yaml
[ -r "$config" ] || fail 'Missing local K3s configuration'
for command in k3s timeout guest-k3s pod-traffic awk; do
    command -v "$command" >/dev/null || fail "Missing $command"
done
fixture=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
manifests=$(CDPATH='' cd -- "$fixture/.." && pwd)
[ -r "$manifests/owners.yaml" ] && [ -r "$manifests/router.yaml" ] || fail 'Missing lab manifests'
umask 077
mkdir "$out"
router=forge-router
owner=forge-owner3
pods='forge-owner1-0 forge-owner2-0 forge-owner3-0 forge-router-0'
traffic_pid=

cleanup() {
    status=$?
    trap - EXIT HUP INT TERM
    if [ -n "$traffic_pid" ]; then
        touch "$out/$phase.stop" || :
        kill -TERM "$traffic_pid" 2>/dev/null || :
        wait "$traffic_pid" 2>/dev/null || :
    fi
    if [ "$status" -ne 0 ]; then
        printf 'Evidence retained at %s. Inspect lab state before any restart.\n' "$out" >&2
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

kc() (
    limit=$1
    shift
    ulimit -f 1024
    exec timeout -k 3 "$limit" k3s kubectl --kubeconfig "$config" \
        --server https://127.0.0.1:6443 --namespace default "$@"
)
validate() { timeout -k 1 5 guest-k3s "$@"; }
router_exec() (
    limit=$1
    shift
    kc "$limit" exec "pod/$router-0" -c cache -- "$@"
)
event() { printf '%s\n' "$*" >>"$out/timeline"; }

binding() (
    claim=$1 label=$2
    pv=$(kc 10 get "pvc/$claim" -o 'jsonpath={.spec.volumeName}') || exit 1
    case "$pv" in ''|*[!a-z0-9.-]*) fail "Invalid PV for $claim";; esac
    kc 10 get "pvc/$claim" -o json >"$out/$label.$claim.pvc.json" &&
        kc 10 get "pv/$pv" -o json >"$out/$label.$claim.pv.json" &&
        validate volume "$claim" "$out/$label.$claim.pvc.json" "$out/$label.$claim.pv.json"
)
container_snapshot() (
    pod=$1 label=$2
    # Keep the UID and container status from one API response. Require the
    # same UID again when joining this with the mount/PVC verification.
    status=$(kc 5 get "pod/$pod" -o 'go-template=
{{- if and (not .metadata.deletionTimestamp) (eq (len .status.containerStatuses) 1) -}}
    {{- $cache := index .status.containerStatuses 0 -}}
    {{- if and (eq $cache.name "cache") $cache.ready $cache.state.running -}}
        {{- printf "%s %s %v" .metadata.uid $cache.containerID $cache.restartCount -}}
    {{- end -}}
{{- end -}}') || exit 1
    # The template emits three whitespace-free scalar fields.
    set -- $status
    [ "$#" = 3 ] && [ "$3" = 0 ] || fail "$pod needs a running cache with zero container restarts"
    case "$1" in ''|*[!a-zA-Z0-9-]*) fail "Invalid pod UID for $pod";; esac
    case "$2" in containerd://*) container=${2#containerd://};; *) fail "Invalid container ID for $pod";; esac
    case "$container" in ''|*[!a-f0-9]*) fail "Invalid container ID for $pod";; esac
    [ "${#container}" = 64 ] || fail "Invalid container ID length for $pod"
    printf '%s %s %s\n' "$1" "$2" "$3" >"$out/$label.$pod.container"
)
same_containers() (
    check=$1 reference=$2
    shift 2
    for pod in "$@"; do
        container_snapshot "$pod" "$check" &&
            cmp -s "$out/$check.$pod.container" "$out/$reference.$pod.container" ||
            fail "$pod changed UID or container during $check"
    done
)
identity() (
    kc 10 get "pod/$1" -o json >"$out/$2.$1.json" || exit 1
    mount=$(validate mount "$1" <"$out/$2.$1.json") || exit 1
    claim=${mount#* }
    [ "$claim" = "data-$1" ] || fail "Wrong /data claim for $1"
    mounted_binding=$(binding "$claim" "$2") || exit 1
    container_snapshot "$1" "$2" || exit 1
    read -r uid container restarts <"$out/$2.$1.container"
    [ "$uid" = "${mount%% *}" ] || fail "$1 changed UID during identity capture"
    printf '%s %s\n' "${mount%% *}" "$mounted_binding"
)
same_binding() (
    expected=${1#* }
    actual=$(binding "${expected%% *}" "$2") || exit 1
    [ "$actual" = "$expected" ] || fail "Volume binding changed for ${expected%% *}"
)
replaced() {
    [ "${1%% *}" != "${2%% *}" ] && [ "${1#* }" = "${2#* }" ] ||
        fail 'Expected a new pod UID and unchanged /data binding'
    read -r old_uid old_container old_restarts <"$out/initial.$3.container"
    read -r new_uid new_container new_restarts <"$out/$4.$3.container"
    [ "$old_uid" = "${1%% *}" ] && [ "$new_uid" = "${2%% *}" ] &&
        [ "$old_restarts:$new_restarts" = 0:0 ] && [ "$old_container" != "$new_container" ] ||
        fail "Replacement $3 lacks a fresh zero-restart container"
}
placement() {
    # Deliberate word splitting of the fixed four-pod roster.
    kc 10 get pods $pods -o json >"$out/$1.placement.json"
    validate placement <"$out/$1.placement.json"
}
rollout() { kc 45 rollout status "statefulset/$1" --timeout=40s; }
absent() (
    replicas=$(kc 5 get "statefulset/$1" -o 'jsonpath={.spec.replicas}') || exit 1
    remaining=$(kc 5 get "pod/$1-0" --ignore-not-found -o name) || exit 1
    [ "$replicas" = 0 ] && [ -z "$remaining" ]
)
scale_down() {
    policy=$(kc 10 get "statefulset/$1" -o 'jsonpath={.spec.persistentVolumeClaimRetentionPolicy.whenScaled}')
    [ "$policy" = Retain ] || fail "Refusing to scale $1 without Retain"
    kc 10 scale "statefulset/$1" --current-replicas=1 --replicas=0
    tries=0
    until absent "$1"; do
        tries=$((tries + 1))
        [ "$tries" -lt 15 ] || fail "$1 did not reach zero replicas with no pod"
        sleep 1
    done
}
scale_up() {
    absent "$1" || fail "$1 was not confirmed absent"
    kc 10 scale "statefulset/$1" --current-replicas=0 --replicas=1
    rollout "$1"
}
health() (
    label=$1 expected=$2 status=0 want=0
    [ "$expected" = full ] || want=1
    router_exec 8 forge-service guest-health /data >"$out/$label.health.json" || status=$?
    [ "$status" = "$want" ] && validate health "$expected" 1 <"$out/$label.health.json" >/dev/null
)
wait_health() (
    tries=0
    until health "$@"; do
        tries=$((tries + 1))
        [ "$tries" -lt 10 ] || fail "Health did not reach $2 at $1"
        sleep 1
    done
)
debt() (
    label=$1
    router_exec 8 forge-service repair-status /data >"$out/$label.debt.json" || exit 1
    # The versioned verifier checks both the top-level and group totals.
    entries=$(awk -F '"entries"[[:space:]]*:[[:space:]]*' 'NF > 1 {
        value=$2; sub(/[^0-9].*$/, "", value)
        if (value ~ /^(0|[1-9][0-9]*)$/ && length(value) <= 3) print value
        exit
    }' "$out/$label.debt.json")
    [ -n "$entries" ] && validate debt 1 "$entries" <"$out/$label.debt.json" || exit 1
    printf '%s\n' "$entries"
)
load() {
    operation=$1 start=$2 count=$3 label=$4
    router_exec 8 /usr/local/bin/guest-load "$operation" 19000 "$start" "$count" >"$out/$label.load.json"
    validate load "$operation" 19000 "$start" "$count" <"$out/$label.load.json" >/dev/null
}
start_traffic() {
    phase=$1 first=$2 window=$3
    (
        ulimit -f 2048
        exec timeout -k 2 115 pod-traffic 19000 "$first" "$window" "$out/$phase.stop"
    ) >"$out/$phase.jsonl" 2>"$out/$phase.stderr" &
    traffic_pid=$!
}
witness() (
    tries=0
    while kill -0 "$traffic_pid" 2>/dev/null && [ "$tries" -lt 40 ]; do
        if awk -v mode=witness -v first="$first" -v fence="$1" \
            -f "$fixture/ledger.awk" "$out/$phase.jsonl" >"$out/$2.witness" 2>"$out/$2.witness.stderr"; then
            exit 0
        fi
        tries=$((tries + 1))
        sleep .25
    done
    fail "No foreground witness for $2"
)
finish_traffic() {
    touch "$out/$phase.stop"
    status=0
    wait "$traffic_pid" || status=$?
    traffic_pid=
    [ "$status" = 0 ] || fail "Traffic client $phase failed ($status)"
    awk -v mode=final -v first="$first" -v fence="$1" -f "$fixture/ledger.awk" \
        "$out/$phase.jsonl" >"$out/$phase.ledger.csv"
}
verify_ledger() {
    # coalesce contiguous acknowledgements without filling gaps left by unknown writes
    awk -F, 'NR == 2 {first=last=$1; next} NR > 2 {
        if ($1 != last+1) {print first, last-first+1; first=$1}
        last=$1
    } END {if (NR > 1) print first, last-first+1}' "$out/overlap.ledger.csv" >"$out/ranges"
    [ -s "$out/ranges" ] || fail 'Expected nonempty ranges from the acknowledged ledger'
    while read -r start count; do load verify "$start" "$count" "$1-$start"; done <"$out/ranges"
}

kc 10 get nodes -o json >"$out/nodes.json"
validate nodes <"$out/nodes.json"
existing=$(kc 10 get -f "$manifests/owners.yaml" -f "$manifests/router.yaml" --ignore-not-found -o name)
[ -z "$existing" ] || fail 'Use a fresh lab with no Forge objects'
claims=$(kc 10 get pvc -o name)
[ -z "$claims" ] || fail 'Use a fresh default namespace with no claims'
kc 15 create -f "$manifests/owners.yaml"
for node in 1 2 3; do rollout "forge-owner$node"; done
kc 15 create -f "$manifests/router.yaml"
rollout "$router"
placement initial
old_router=$(identity "$router-0" initial)
old_owner=$(identity "$owner-0" initial)
peer1=$(identity forge-owner1-0 initial)
peer2=$(identity forge-owner2-0 initial)
event "initial-router $old_router"
event "initial-owner $old_owner"
wait_health initial full
[ "$(debt initial)" = 0 ] || fail 'Unexpected initial debt'
load seed 0 32 initial-seed

start_traffic overlap 1024 90
witness 0 healthy
[ "$(identity "$owner-0" before-stop)" = "$old_owner" ] || fail 'Owner changed before intentional removal'
cmp -s "$out/before-stop.$owner-0.container" "$out/initial.$owner-0.container" ||
    fail 'Owner container changed before intentional removal'
same_containers before-stop initial "$router-0" forge-owner1-0 forge-owner2-0
event 'owner-stop-request'
scale_down "$owner"
same_binding "$old_owner" degraded
wait_health degraded one_unavailable
same_containers fence initial "$router-0" forge-owner1-0 forge-owner2-0
absent "$owner" || fail 'Owner returned before the outage fence'
line_count=$(wc -l <"$out/overlap.jsonl")
fence=$((line_count + 0))
event "owner-absent fence=$fence"
witness "$fence" degraded
finish_traffic "$fence"
absent "$owner" || fail 'Owner returned before the degraded client stopped'
[ "$(identity "$router-0" degraded)" = "$old_router" ] || fail 'Unexpected router replacement during foreground outage'
same_containers after-witness initial "$router-0" forge-owner1-0 forge-owner2-0

IFS=, read -r attempted acked degraded_acks unknown <"$out/overlap.ledger.csv"
owed=$(debt degraded)
[ "$owed" -ge "$degraded_acks" ] && [ "$owed" -le "$attempted" ] ||
    fail 'Degraded debt is outside the foreground acknowledgement and attempt bounds'
event "degraded-finished attempted=$attempted acknowledged=$acked after-fence=$degraded_acks unacknowledged=$unknown debt=$owed"

event 'intentional-router-gap-start (foreground client stopped)'
scale_down "$router"
same_binding "$old_router" restart-gap
same_binding "$old_owner" restart-gap
absent "$owner" || fail 'Owner is required to stay absent throughout the router gap'
scale_up "$router"
new_router=$(identity "$router-0" restarted)
replaced "$old_router" "$new_router" "$router-0" restarted
wait_health restarted one_unavailable
[ "$(debt restarted)" = "$owed" ] || fail 'Repair debt changed across cold router restart'
event "intentional-router-gap-end $new_router"
load verify 0 32 restarted-seeds
verify_ledger restarted
absent "$owner" || fail 'Owner returned before the cold ledger verification'
[ "$(debt cold-verified)" = "$owed" ] || fail 'Debt changed during cold verification'
same_containers cold-verified restarted "$router-0"
same_containers cold-verified initial forge-owner1-0 forge-owner2-0
event "verified-while-owner-absent count=$acked debt=$owed"

scale_up "$owner"
new_owner=$(identity "$owner-0" repaired)
replaced "$old_owner" "$new_owner" "$owner-0" repaired
tries=0
until health repaired full && [ "$(debt repaired)" = 0 ]; do
    tries=$((tries + 1))
    [ "$tries" -lt 15 ] || fail 'Health or repair debt did not converge'
    sleep 1
done
event "repair-drained $new_owner"
placement repaired
verify_ledger repaired
start_traffic resumed 2048 30
witness 0 resumed
finish_traffic 0
health final full
[ "$(debt final)" = 0 ]
[ "$(identity "$router-0" final)" = "$new_router" ]
[ "$(identity "$owner-0" final)" = "$new_owner" ]
[ "$(identity forge-owner1-0 final)" = "$peer1" ]
[ "$(identity forge-owner2-0 final)" = "$peer2" ]
cmp -s "$out/final.$router-0.container" "$out/restarted.$router-0.container" ||
    fail 'Replacement router container changed before final verification'
cmp -s "$out/final.$owner-0.container" "$out/repaired.$owner-0.container" ||
    fail 'Returned owner container changed before final verification'
for pod in forge-owner1-0 forge-owner2-0; do
    cmp -s "$out/final.$pod.container" "$out/initial.$pod.container" ||
        fail "$pod changed before final verification"
done
event 'PASS foreground traffic, cold router reopen with owner absent, and post-repair progress'
tail -n 1 "$out/timeline"
