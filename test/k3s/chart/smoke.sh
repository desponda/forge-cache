#!/bin/sh
# Inside the fresh single-node offline K3s guest only.
set -efu

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

[ "$#" -eq 1 ] && [ "$1" = --disposable-lab ] ||
    fail 'Usage inside the disposable guest: sh smoke.sh --disposable-lab'
[ -r /proc/cmdline ] && IFS= read -r cmdline </proc/cmdline ||
    fail 'Cannot read the lab kernel command line.'
control_guest=no
single_guest=no
for argument in $cmdline; do
    case "$argument" in
        forgeid=1) [ "$control_guest" = no ] || fail 'Duplicate forgeid marker.'; control_guest=yes ;;
        nodes=1) [ "$single_guest" = no ] || fail 'Duplicate nodes marker.'; single_guest=yes ;;
        forgeid=*|nodes=*) fail 'Unexpected lab kernel marker.' ;;
    esac
done
[ "$control_guest" = yes ] && [ "$single_guest" = yes ] ||
    fail 'Requires forgeid=1 and nodes=1 in the disposable guest.'

config=/etc/rancher/k3s/k3s.yaml
[ -f "$config" ] && [ -r "$config" ] || fail 'Requires the lab K3s kubeconfig.'
for tool in timeout k3s guest-k3s; do
    command -v "$tool" >/dev/null || fail "Missing $tool."
done
artifact=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
[ -f "$artifact/initial.yaml" ] && [ -f "$artifact/reopen.yaml" ] ||
    fail 'Render initial.yaml and reopen.yaml next to this script.'

sts=forge-guest
pod=forge-guest-0
claim=data-forge-guest-0
started=no
umask 077

kc_in() (
    namespace=$1
    duration=$2
    shift 2
    capture=$(mktemp -d "$scratch/kc.XXXXXX") || exit 1
    trap 'rm -rf -- "$capture"' EXIT
    status=0
    (
        ulimit -f 1024 || exit 1
        exec timeout -k 5 "$duration" k3s kubectl --kubeconfig "$config" \
            --server https://127.0.0.1:6443 --namespace "$namespace" "$@"
    ) >"$capture/out" 2>"$capture/err" || status=$?
    head -c 4096 "$capture/err" >&2
    bytes=$(wc -c <"$capture/out") || exit 1
    if [ "$bytes" -ge 524288 ]; then
        printf '%s\n' 'Kubectl stdout reached the capture limit.' >&2
        exit 125
    fi
    cat "$capture/out" || exit 1
    exit "$status"
)

kc() {
    kc_in default "$@"
}

diagnose() {
    printf '%s\n' 'Lab workload failed. Resources remain for inspection.' >&2
    kc 8 get "statefulset/$sts" --ignore-not-found \
        -o 'custom-columns=NAME:.metadata.name,READY:.status.readyReplicas' >&2 || :
    kc 8 get "pod/$pod" --ignore-not-found \
        -o 'custom-columns=NAME:.metadata.name,PHASE:.status.phase,WAITING:.status.containerStatuses[*].state.waiting.reason,INIT:.status.initContainerStatuses[*].state.waiting.reason' >&2 || :
    kc 8 get "pvc/$claim" --ignore-not-found \
        -o 'custom-columns=NAME:.metadata.name,PHASE:.status.phase,CLASS:.spec.storageClassName' >&2 || :
    for container in require-existing-store cache; do
        kc 8 logs "pod/$pod" -c "$container" --tail=12 --limit-bytes=2048 >&2 || :
    done
}

on_exit() {
    result=$1
    trap - EXIT
    trap '' HUP INT TERM
    if [ "$result" -ne 0 ] && [ "$started" = yes ]; then
        diagnose
    fi
    rm -rf -- "$scratch"
    exit "$result"
}

scratch=$(mktemp -d)
trap 'on_exit "$?"' EXIT
trap 'exit 1' HUP INT TERM

node=$(kc 15 get nodes -o name) || fail 'Cannot inspect lab nodes.'
[ "$node" = node/forge-node1 ] || fail 'Expected only lab node forge-node1.'
kc 20 wait "$node" --for=condition=Ready --timeout=15s
kc_in kube-system 25 rollout status deployment/local-path-provisioner --timeout=20s
existing=$(kc 15 get pods,statefulsets,deployments,daemonsets,replicasets,jobs,cronjobs,pvc -o name) ||
    fail 'Cannot verify the default namespace is fresh.'
[ -z "$existing" ] || fail 'Expected no existing workloads or claims in default.'
existing=$(kc 15 get "service/$sts" --ignore-not-found -o name) ||
    fail 'Cannot check for the lab Service.'
[ -z "$existing" ] || fail 'The lab Service already exists.'

check_chart_manifest() (
    phase=$1
    expected=$(printf '"Service"/"%s"\n"StatefulSet"/"%s"\ncontainer="cache"' "$sts" "$sts")
    if [ "$phase" = reopen ]; then
        expected=$(printf '%s\nstrict="1"\ninit="require-existing-store"' "$expected")
    fi
    # Both renders have the same resource names. Check the restart mode
    # before either render can open a claim or write fixture data.
    observed=$(kc 30 create --dry-run=client -f "$artifact/$phase.yaml" -o 'go-template=
{{- printf "%q/%q\n" .kind .metadata.name -}}
{{- if eq .kind "StatefulSet" -}}
    {{- range .spec.template.spec.containers -}}
        {{- printf "container=%q\n" .name -}}
        {{- range .env -}}
            {{- if eq .name "FORGE_REQUIRE_EXISTING_STORE" -}}
                {{- printf "strict=%q\n" .value -}}
            {{- end -}}
        {{- end -}}
    {{- end -}}
    {{- range .spec.template.spec.initContainers -}}
        {{- printf "init=%q\n" .name -}}
    {{- end -}}
{{- end -}}') || fail "Cannot inspect the $phase manifest."
    [ "$observed" = "$expected" ] || fail "Unexpected objects or restart mode in the $phase manifest."
)
check_chart_manifest initial
check_chart_manifest reopen

claim_identity() (
    pvc=$(kc 15 get "pvc/$claim" \
        -o jsonpath='{.metadata.uid}{" "}{.spec.volumeName}{" "}{.status.phase}{" "}{.spec.storageClassName}') ||
        exit 1
    set -- $pvc
    [ "$#" -eq 4 ] && [ "$3" = Bound ] && [ "$4" = local-path ] ||
        fail 'Expected a bound local-path PVC with an identity and PV.'
    case "$2" in ''|*[!a-z0-9.-]*) fail 'Invalid lab PV name.' ;; esac
    binding=$(kc 15 get "pv/$2" \
        -o jsonpath='{.metadata.uid}{" "}{.spec.claimRef.namespace}{" "}{.spec.claimRef.name}{" "}{.spec.claimRef.uid}{" "}{.status.phase}') ||
        exit 1
    pv_uid=${binding%% *}
    [ -n "$pv_uid" ] && [ "${binding#* }" = "default $claim $1 Bound" ] ||
        fail 'PV does not bind back to the expected PVC.'
    printf '%s %s %s\n' "$1" "$2" "$pv_uid"
)

pod_uid() (
    uid=$(kc 15 get "pod/$pod" -o jsonpath='{.metadata.uid}') || exit 1
    [ -n "$uid" ] || fail 'Missing lab pod identity.'
    printf '%s\n' "$uid"
)

load() (
    mode=$1
    receipt="$scratch/load.json"
    kc 60 exec "pod/$pod" -c cache -- /usr/local/bin/guest-load "$mode" 9092 0 32 >"$receipt" ||
        fail "Guest workload $mode failed."
    guest-k3s load "$mode" 9092 0 32 <"$receipt" ||
        fail "Invalid $mode workload receipt."
    tr -d '\r\n' <"$receipt" || exit 1
    printf '\n'
)

# The same snapshots are checked locally and printed in the private console.
chart_witness() (
    phase=$1
    pv=${2#* }
    pv=${pv%% *}
    witness="$scratch/chart-$phase.json"
    kc 15 get "pod/$pod" "pvc/$claim" "pv/$pv" -o json >"$witness" ||
        fail 'Cannot capture chart witness.'
    bytes=$(wc -c <"$witness") || fail 'Cannot measure chart witness.'
    [ "$bytes" -gt 0 ] && [ "$bytes" -le 131072 ] || fail 'Invalid chart witness size.'
    json=$(tr -d '\r\n' <"$witness") || fail 'Cannot format chart witness.'
    printf 'chart-%s %s\n' "$phase" "$json"
)

started=yes
kc 60 create -f "$artifact/initial.yaml"
kc 140 rollout status "statefulset/$sts" --timeout=120s
kc 30 wait "pvc/$claim" --for=jsonpath='{.status.phase}'=Bound --timeout=20s
before_claim=$(claim_identity)
before_pod=$(pod_uid)
load seed
load verify
chart_witness before "$before_claim"
pod_now=$(pod_uid)
claim_now=$(claim_identity)
[ "$pod_now" = "$before_pod" ] || fail 'Pod changed during seeding.'
[ "$claim_now" = "$before_claim" ] || fail 'Volume binding changed during seeding.'

kc 60 apply -f "$artifact/reopen.yaml"
kc 140 rollout status "statefulset/$sts" --timeout=120s
after_pod=$(pod_uid)
after_claim=$(claim_identity)
[ "$after_pod" != "$before_pod" ] || fail 'Rollout did not replace the pod.'
[ "$after_claim" = "$before_claim" ] || fail 'PVC or PV identity changed.'
load verify
chart_witness after "$after_claim"
pod_now=$(pod_uid)
claim_now=$(claim_identity)
[ "$pod_now" = "$after_pod" ] || fail 'Pod changed during reopen verification.'
[ "$claim_now" = "$before_claim" ] || fail 'Volume binding changed during reopen verification.'
guest-k3s chart-reopen "$scratch/chart-before.json" "$scratch/chart-after.json" ||
    fail 'Strict reopen or retained binding witness validation failed.'
printf '%s\n' 'PASS: pod replaced, claim retained, 32 blobs verified after reopen.'
