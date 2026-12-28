# Sourced only by rolling.sh --with-pod-cycle.
pod_limits=(FORGE_MAX_BYTES=1048576 FORGE_MAX_OBJECTS=128 FORGE_MAX_PARTS=256)

pod_uid() {
    printf '10000000-0000-0000-0000-%012d\n' "$1"
}

pod_cycle_scratch() {
    local used
    used=$(du -sk -- "$run") || fail 'cannot sample replay scratch'
    used=${used%%[[:space:]]*}
    [[ $used =~ ^[0-9]+$ ]] && ((used <= 524288)) || fail 'replay scratch exceeded 512 MiB at checkpoint'
    printf '%s\t%s\n' "$phase" "$used" >>"$run/pod-scratch.tsv"
}

pod_cycle_refused() {
    local label=$1 slot=$2 uid=$3 pin=$4 rc=0 port=$((base + $2))
    closed "$port"
    launch 9 "$run/$label.out" "$run/$label.err" timeout -k 5s 20s "${clean[@]}" \
        "${pod_limits[@]}" "$forge" pod-cycle-owner "$(actor_dir "$slot")" "$uid" "$pin" "$port"
    wait "${jobs[9]}" || rc=$?
    unset 'jobs[9]'
    [[ $rc == 1 && ! -s $run/$label.out ]] &&
        grep -Fxq 'Error: "pod UID, cycle pin, quotas or store files changed"' "$run/$label.err" ||
        fail "$label did not refuse the wrong identity before readiness"
    closed "$port"
}

pod_cycle_reopen() {
    phase=pod-reopen
    stop_jobs 2 || fail 'same Pod restart did not stop cleanly'
    pod_cycle_refused wrong-uid 2 "$(pod_uid 8)" "${pins[2]}"
    start_cas 2
    build same-pod-warm 0 --noremote_upload_local_results 2 0
}

pod_cycle_crash() {
    local pid=${jobs[2]} status=0 dir
    same_child "$pid" "${births[2]}" || fail 'victim PID identity lost'
    kill -KILL "$pid" || fail 'could not kill victim'
    wait "$pid" || status=$?
    unset 'jobs[2]'
    [[ $status == 137 ]] || fail 'victim did not exit by SIGKILL'
    closed "$((base + 2))"
    dir=$(actor_dir 2)
    sha256sum -- "$dir/pod-cycle.v1" "$dir/store/payload.v1.seg" \
        "$dir/store/index.cycle.v1.redb" >"$run/lost-owner.sha256"
}

pod_cycle_replacement_fences() {
    pod_cycle_refused old-pin-new-root 8 "$(pod_uid 8)" "${pins[2]}"
    pod_cycle_refused old-uid-new-root 8 "$(pod_uid 2)" "${pins[8]}"
}
