#!/bin/sh
# In forge-node1 of the fresh, disposable offline four-guest K3s lab, run
# sh test/k3s/smoke.sh. Keep the manifests alongside this script. Install
# guest-k3s and GNU timeout on PATH and preload forge-cache:rust-dev on every
# guest. The image must contain forge-service and /usr/local/bin/guest-load.
# The lab uses K3s local-path storage and private guest links on one host.
# The run leaves the StatefulSets and their persistent volumes for inspection.
set -efu

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

[ "$#" -eq 0 ] || fail 'Usage: sh test/k3s/smoke.sh'
[ -r /proc/cmdline ] && IFS= read -r cmdline </proc/cmdline ||
    fail 'Cannot read the lab kernel command line.'
control_guest=no
four_guests=no
for argument in $cmdline; do
    case "$argument" in
        forgeid=1) control_guest=yes ;;
        nodes=4) four_guests=yes ;;
        forgeid=*|nodes=*) fail 'Unexpected lab kernel marker.' ;;
    esac
done
[ "$control_guest" = yes ] && [ "$four_guests" = yes ] ||
    fail 'Requires the control guest with forgeid=1 and nodes=4.'
config=/etc/rancher/k3s/k3s.yaml
[ -f "$config" ] && [ -r "$config" ] || fail 'Requires the local K3s kubeconfig.'
for tool in timeout k3s guest-k3s; do
    command -v "$tool" >/dev/null || fail "Missing $tool."
done

artifact=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
[ -f "$artifact/owners.yaml" ] && [ -f "$artifact/router.yaml" ] ||
    fail 'Expected adjacent owners.yaml and router.yaml.'
scratch=$(mktemp -d)
trap 'on_exit "$?"' EXIT
trap 'exit 1' HUP INT TERM

router=forge-router
owner1=forge-owner1
owner2=forge-owner2
owner3=forge-owner3
audit_pod=forge-owner3-audit
audit_create_pending=no
audit_uid=
audit_restore=no
pods="pod/$owner1-0 pod/$owner2-0 pod/$owner3-0 pod/$router-0"

bounded() (
    limit=$1
    shift
    capture=$(mktemp -d "$scratch/kc.XXXXXX") || exit 1
    trap 'rm -rf -- "$capture"' EXIT
    status=0
    (
        # Bound writes even when the caller uses command substitution.
        ulimit -f 1024 || exit 1
        exec timeout -k 5 "$limit" "$@"
    ) >"$capture/out" 2>"$capture/err" || status=$?
    head -c 4096 "$capture/err" >&2
    out_bytes=$(wc -c <"$capture/out") || exit 1
    if [ "$out_bytes" -ge 524288 ]; then
        printf '%s\n' 'Command stdout reached the capture limit.' >&2
        exit 125
    fi
    cat "$capture/out" || exit 1
    exit "$status"
)

kc() (
    limit=$1
    shift
    bounded "$limit" k3s kubectl --kubeconfig "$config" \
        --server https://127.0.0.1:6443 --namespace default "$@"
)

validate() {
    bounded 5 guest-k3s "$@"
}

router_exec() (
    limit=$1
    shift
    kc "$limit" exec "pod/$router-0" -- "$@"
)

rollout() {
    kc 130 rollout status "statefulset/$1" --timeout=120s
}

assert_placement() {
    kc 15 get $pods -o json >"$scratch/pods.json" &&
        validate placement <"$scratch/pods.json"
}

volume_identity() (
    claim=$1
    # Only extract the lookup key here. The validator checks the full binding.
    pv=$(kc 15 get "pvc/$claim" -o jsonpath='{.spec.volumeName}') || exit 1
    case "$pv" in
        ''|*[!a-z0-9.-]*) fail "Invalid PV name for $claim." ;;
    esac
    kc 15 get "pvc/$claim" -o json >"$scratch/pvc.json" &&
        kc 15 get "pv/$pv" -o json >"$scratch/pv.json" &&
        validate volume "$claim" "$scratch/pvc.json" "$scratch/pv.json"
)

pod_identity() (
    pod=$1-0
    kc 15 get "pod/$pod" -o json >"$scratch/pod.json" || exit 1
    mount=$(validate mount "$pod" <"$scratch/pod.json") || exit 1
    uid=${mount%% *}
    claim=${mount#* }
    [ "$claim" = "data-$pod" ] || fail "Unexpected /data claim for $pod."
    binding=$(volume_identity "$claim") || exit 1
    printf '%s %s\n' "$uid" "$binding"
)

assert_volume() (
    expected=${1#* }
    actual=$(volume_identity "${expected%% *}") || fail "Cannot check volume during $2."
    [ "$actual" = "$expected" ] || fail "PVC or PV identity changed during $2."
)

assert_replaced() (
    [ "${1%% *}" != "${2%% *}" ] || fail "$3 pod UID did not change."
    [ "${1#* }" = "${2#* }" ] || fail "$3 changed its /data binding."
)

scale_down() (
    policy=$(kc 15 get "statefulset/$1" \
        -o jsonpath='{.spec.persistentVolumeClaimRetentionPolicy.whenScaled}') || exit 1
    case "$policy" in
        ''|Retain) ;;
        *) fail "Refusing to scale $1 with PVC retention policy $policy." ;;
    esac
    kc 20 scale "statefulset/$1" --current-replicas=1 --replicas=0 || exit 1
    tries=0
    while [ "$tries" -lt 25 ]; do
        remaining=$(kc 5 get "pod/$1-0" --ignore-not-found -o name) || exit 1
        [ -n "$remaining" ] || exit 0
        tries=$((tries + 1))
        sleep 2
    done
    fail "Pod $1-0 did not terminate."
)

scale_up() {
    kc 20 scale "statefulset/$1" --current-replicas=0 --replicas=1 &&
        rollout "$1"
}

sample_failure() (
    kind=$1
    shift
    printf '%s\n' "$*" >"$scratch/$kind.failed"
    for part in json stderr validator; do
        cp "$scratch/$kind.$part" "$scratch/$kind.failed.$part"
    done
)

wait_health() (
    expected=$1
    wanted_generation=${2-}
    expected_status=0
    [ "$expected" = full ] || expected_status=1
    tries=0
    while [ "$tries" -lt 20 ]; do
        status=0
        : >"$scratch/health.validator"
        router_exec 8 forge-service guest-health /data >"$scratch/health.json" \
            2>"$scratch/health.stderr" || status=$?
        if [ "$status" -eq "$expected_status" ] &&
           found=$(validate health "$expected" <"$scratch/health.json" \
               2>"$scratch/health.validator"); then
            if [ -n "$wanted_generation" ] && [ "$found" != "$wanted_generation" ]; then
                sample_failure health "Expected generation $wanted_generation, got $found."
                fail "Membership generation changed to $found."
            fi
            printf 'guest-health ' >&2
            cat "$scratch/health.json" >&2
            printf '%s\n' "$found"
            exit 0
        fi
        sample_failure health "Expected $expected, generation ${wanted_generation:-any}, exec exit $status."
        tries=$((tries + 1))
        sleep 2
    done
    fail "Expected guest-health $expected, last exec exit $status."
)

wait_debt() (
    expected=$1
    tries=0
    while [ "$tries" -lt 20 ]; do
        status=0
        : >"$scratch/debt.validator"
        router_exec 8 forge-service repair-status /data >"$scratch/debt.json" \
            2>"$scratch/debt.stderr" || status=$?
        if [ "$status" -eq 0 ] &&
           validate debt "$generation" "$expected" <"$scratch/debt.json" \
               2>"$scratch/debt.validator"; then
            printf 'repair-status '
            cat "$scratch/debt.json"
            exit 0
        fi
        sample_failure debt "Expected $expected repairs, generation $generation, exec exit $status."
        tries=$((tries + 1))
        sleep 2
    done
    fail "Expected exactly $expected durable repairs for generation $generation."
)

load() {
    router_exec 60 /usr/local/bin/guest-load "$1" 19000 "$2" "$3" \
        >"$scratch/load.result" 2>"$scratch/load.stderr" ||
        fail "Routed workload failed for $1 $2 $3."
    validate load "$1" 19000 "$2" "$3" <"$scratch/load.result" >/dev/null \
        2>"$scratch/load.validator" || fail "Missing or incorrect routed workload receipt for $1 $2 $3."
    print_receipt '' "$scratch/load.result"
}

print_receipt() {
    printf '%s' "$1"
    tr -d '\r\n' <"$2"
    printf '\n'
}

audit_absent() (
    present=$(kc 15 get "pod/$audit_pod" --ignore-not-found -o name) &&
        [ -z "$present" ]
)

remove_audit() {
    [ "$audit_create_pending" = no ] && [ -n "$audit_uid" ] || return 1
    observed_uid=$(kc 15 get "pod/$audit_pod" --ignore-not-found \
        -o 'jsonpath={.metadata.uid}') || return 1
    if [ -n "$observed_uid" ]; then
        [ "$observed_uid" = "$audit_uid" ] || return 1
        # The API checks the UID atomically with deletion. A name lookup
        # alone cannot prevent removal of a replacement Pod.
        if kc 20 delete --raw "/api/v1/namespaces/default/pods/$audit_pod" -f - <<EOF
{"apiVersion":"v1","kind":"DeleteOptions","preconditions":{"uid":"$audit_uid"}}
EOF
        then
            kc 65 wait "pod/$audit_pod" --for=delete --timeout=60s || audit_absent || return 1
        else
            audit_absent || return 1
        fi
    fi
    audit_absent || return 1
    audit_uid=
}

restore_owner() (
    [ "$audit_create_pending" = no ] && [ -z "$audit_uid" ] || exit 1
    audit_absent && assert_volume "$after_owner3" 'owner audit cleanup' || exit 1
    replicas=$(kc 15 get "statefulset/$owner3" -o jsonpath='{.spec.replicas}') || exit 1
    case "$replicas" in
        0) scale_up "$owner3" ;;
        1) rollout "$owner3" ;;
        *) exit 1 ;;
    esac
)

on_exit() {
    result=$1
    trap - EXIT
    trap '' HUP INT TERM
    if [ "$result" -ne 0 ]; then
        set +e
        for part in health.failed health.failed.json health.failed.stderr health.failed.validator \
            debt.failed debt.failed.json debt.failed.stderr debt.failed.validator \
            load.stderr load.validator load.result audit.stderr audit.validator audit.result \
            audit.create.stderr audit.command audit.restore-health; do
            [ -s "$scratch/$part" ] || continue
            printf 'diagnostic %s (first 2048 bytes)\n' "$part" >&2
            head -c 2048 "$scratch/$part" >&2
            printf '\n' >&2
        done
        if [ "$audit_create_pending" = yes ]; then
            printf '%s\n' 'FAIL: Audit Pod creation is unresolved. Leave owner 3 stopped until the create outcome is resolved.' >&2
        elif [ -n "$audit_uid" ] && ! remove_audit >/dev/null; then
            printf '%s\n' 'FAIL: Audit Pod removal was not confirmed. Confirm absence before restoring owner 3.' >&2
        elif [ "$audit_restore" = yes ] && ! restore_owner >/dev/null; then
            printf '%s\n' 'FAIL: Owner 3 restoration was not confirmed. Inspect the StatefulSet and retained binding.' >&2
        fi
    fi
    rm -rf -- "$scratch"
    exit "$result"
}

audit_identity() (
    # Check the writable claim root and its only consumer in one Pod snapshot.
    uid=$(kc 15 get "pod/$audit_pod" -o 'go-template=
{{- if and (eq .metadata.name "forge-owner3-audit") (eq .metadata.namespace "default")
           (not .metadata.deletionTimestamp) (eq .spec.nodeName "forge-node4")
           (not .spec.hostNetwork) (not .spec.initContainers) (not .spec.ephemeralContainers)
           (eq (len .spec.containers) 1) (eq (len .spec.volumes) 1) -}}
    {{- $cache := index .spec.containers 0 -}}
    {{- $volume := index .spec.volumes 0 -}}
    {{- if and (eq $cache.name "cache") (not $cache.volumeDevices)
               (eq (len $cache.volumeMounts) 1) (eq $volume.name "data") -}}
        {{- $mount := index $cache.volumeMounts 0 -}}
        {{- if and (eq $mount.name "data") (eq $mount.mountPath "/data")
                   (not $mount.subPath) (not $mount.subPathExpr) (not $mount.readOnly)
                   (eq $volume.persistentVolumeClaim.claimName "data-forge-owner3-0")
                   (not $volume.persistentVolumeClaim.readOnly) -}}
            {{- .metadata.uid -}}
        {{- end -}}
    {{- end -}}
{{- end -}}') || exit 1
    [ "$uid" = "$audit_uid" ] || exit 1
    assert_volume "$after_owner3" 'owner audit mount' || exit 1
    printf '%s %s\n' "$uid" "${after_owner3#* }"
)

audit_owner() {
    audit_absent || fail 'Expected no existing audit Pod.'
    audit_restore=yes
    scale_down "$owner3" >"$scratch/audit.command" 2>&1 ||
        fail 'Cannot stop owner 3 for direct verification.'
    assert_volume "$after_owner3" 'owner audit shutdown'
    printf 'owner-audit-stopped %s-0 %s\n' "$owner3" "$after_owner3"
    audit_create_pending=yes
    created_uid=$(kc 30 create -f - -o 'jsonpath={.metadata.uid}' \
        2>"$scratch/audit.create.stderr" <<'YAML'
apiVersion: v1
kind: Pod
metadata:
  name: forge-owner3-audit
spec:
  restartPolicy: Never
  hostNetwork: false
  automountServiceAccountToken: false
  enableServiceLinks: false
  terminationGracePeriodSeconds: 45
  nodeSelector:
    kubernetes.io/os: linux
    kubernetes.io/hostname: forge-node4
  securityContext:
    runAsNonRoot: true
    runAsUser: 1000
    runAsGroup: 1000
    fsGroup: 1000
    fsGroupChangePolicy: OnRootMismatch
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: cache
      image: docker.io/library/forge-cache:rust-dev
      imagePullPolicy: Never
      command: ["forge-service"]
      args: ["/data", "9092"]
      env:
        - name: FORGE_REQUIRE_EXISTING_STORE
          value: "1"
        - name: FORGE_MAX_BYTES
          value: "67108864"
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop: ["ALL"]
      resources:
        requests:
          cpu: 100m
          memory: 128Mi
        limits:
          memory: 512Mi
      readinessProbe:
        exec:
          command: ["forge-service", "check"]
        periodSeconds: 1
        timeoutSeconds: 4
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: data-forge-owner3-0
YAML
    ) || fail 'Cannot confirm creation of the owner audit Pod.'
    case "$created_uid" in
        ''|*[!a-zA-Z0-9-]*) fail 'Missing or invalid UID in the audit Pod create response.' ;;
    esac
    [ "${#created_uid}" -le 253 ] || fail 'Audit Pod create UID is oversized.'
    audit_uid=$created_uid
    audit_create_pending=no
    kc 65 wait "pod/$audit_pod" --for=condition=Ready --timeout=60s \
        >"$scratch/audit.command" 2>&1 || fail 'Owner audit Pod did not become ready.'
    audited=$(audit_identity) || fail 'Cannot confirm the audit Pod mount and retained claim.'
    assert_replaced "$after_owner3" "$audited" "$audit_pod"
    printf 'owner-audit-mount %s %s\n' "$audit_pod" "$audited"
    kc 60 exec "pod/$audit_pod" -c cache -- /usr/local/bin/guest-load verify 9092 0 48 \
        >"$scratch/audit.result" 2>"$scratch/audit.stderr" ||
        fail 'Returning owner failed direct byte verification.'
    validate load verify 9092 0 48 <"$scratch/audit.result" >/dev/null \
        2>"$scratch/audit.validator" || fail 'Missing or incorrect returning owner verification receipt.'
    [ "$(audit_identity)" = "$audited" ] || fail 'Audit Pod or mount changed during verification.'
    print_receipt 'owner-audit-workload ' "$scratch/audit.result"
    remove_audit >"$scratch/audit.command" 2>&1 || fail 'Cannot confirm audit Pod removal.'
    restore_owner >"$scratch/audit.command" 2>&1 || fail 'Cannot restore owner 3 after direct verification.'
    restored=$(pod_identity "$owner3") || fail 'Cannot confirm the restored owner 3 identity.'
    assert_replaced "$after_owner3" "$restored" "$owner3"
    assert_replaced "$audited" "$restored" "$owner3"
    wait_health full "$generation" >/dev/null 2>"$scratch/audit.restore-health" ||
        fail 'Restored owner 3 did not return to full health.'
    printf 'owner-audit-restored %s-0 %s\n' "$owner3" "$restored"
    audit_restore=no
}

kc 15 get nodes -o json >"$scratch/nodes.json"
validate nodes <"$scratch/nodes.json"
existing=$(kc 15 get -f "$artifact/owners.yaml" -f "$artifact/router.yaml" \
    --ignore-not-found -o name) || fail 'Cannot check for existing manifest objects.'
[ -z "$existing" ] || fail "Manifest objects already exist: $existing"
existing=$(kc 15 get $pods --ignore-not-found -o name) || fail 'Cannot check for existing pods.'
[ -z "$existing" ] || fail "Forge pods already exist: $existing"
audit_absent || fail 'Cannot confirm the audit Pod is absent before bootstrapping.'
existing=$(kc 15 get pvc -o name) || fail 'Cannot check for existing claims.'
[ -z "$existing" ] || fail 'Expected no pre-existing PVCs in namespace default.'

kc 60 create -f "$artifact/owners.yaml"
for owner in "$owner1" "$owner2" "$owner3"; do rollout "$owner"; done
kc 60 create -f "$artifact/router.yaml"
rollout "$router"
assert_placement

initial_owner1=$(pod_identity "$owner1")
initial_owner2=$(pod_identity "$owner2")
initial_owner3=$(pod_identity "$owner3")
initial_router=$(pod_identity "$router")
printf '%s initial pod UID, claim, PVC UID, PV name, PV UID %s\n' \
    "$owner1" "$initial_owner1" "$owner2" "$initial_owner2" \
    "$owner3" "$initial_owner3" "$router" "$initial_router"
generation=$(wait_health full)
wait_debt 0
load seed 0 32
load verify 0 32

[ "$(pod_identity "$owner3")" = "$initial_owner3" ] || fail 'Owner 3 changed before outage.'
scale_down "$owner3"
assert_volume "$initial_owner3" 'owner 3 outage'
wait_health one_unavailable "$generation" >/dev/null
load verify 0 32
load seed 32 16
load verify 32 16
wait_debt 16

[ "$(pod_identity "$router")" = "$initial_router" ] || fail 'Router changed before restart.'
scale_down "$router"
assert_volume "$initial_router" 'router restart'
assert_volume "$initial_owner3" 'router restart'
scale_up "$router"
after_router=$(pod_identity "$router")
assert_replaced "$initial_router" "$after_router" "$router"
printf '%s replacement pod and retained volume %s\n' "$router" "$after_router"
wait_health one_unavailable "$generation" >/dev/null
wait_debt 16
load verify 0 48

scale_up "$owner3"
after_owner3=$(pod_identity "$owner3")
assert_replaced "$initial_owner3" "$after_owner3" "$owner3"
printf '%s replacement pod and retained volume %s\n' "$owner3" "$after_owner3"
wait_health full "$generation" >/dev/null
wait_debt 0
load verify 0 48
[ "$(pod_identity "$owner1")" = "$initial_owner1" ] || fail 'Owner 1 identity changed.'
[ "$(pod_identity "$owner2")" = "$initial_owner2" ] || fail 'Owner 2 identity changed.'
[ "$(pod_identity "$owner3")" = "$after_owner3" ] || fail 'Owner 3 changed during rejoin.'
[ "$(pod_identity "$router")" = "$after_router" ] || fail 'Router changed after controlled restart.'
assert_placement
audit_owner
printf '%s\n' 'PASS: Verified 48 blobs, retained volume identities and 16 repairs across router restart. Repair debt cleared after owner rejoin.'
