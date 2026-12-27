# Sourced by run.sh after validating all paths, ports and fixture digests.
launch() {
    start "launcher-$2" "$router" FORGE_SERVICE="$forge" \
        bash "$here/start.sh" "$1" "$root" "$router"
}

stop_launcher() {
    stop "launcher-$1" "$router"
    local port
    for port in "${owner_ports[@]}"; do port_closed "$port"; done
}

replace() {
    timeout -k 2s 15s "${clean[@]}" "$forge" disposable-replace \
        "$authority" 1 "$old_hash" 0 "$old_pin" "$new_pin"
}

replace_trial() {
    local root=$run/cache authority=$run/cache/authority
    local roster=$authority/placement.v1
    local old_hash old_pin old_port new_pin slot port body_hash new_hash rc
    launch --new initial
    build seed both --remote_upload_local_results 0 2
    build warm both --noremote_upload_local_results 2 0
    stop_launcher initial

    phase=replace
    cp "$roster" "$run/placement.before"
    old_hash=$(sha256sum <"$run/placement.before"); old_hash=${old_hash%% *}
    read -r old_port old_pin < <(sed -n '2p' "$run/placement.before")
    [[ $old_port == "$((router + 1))" ]]

    # Model loss of access to the old volume without destroying its bytes.
    mv -- "$root/owner-0" "$run/isolated-original-owner-0"
    mkdir -m 700 "$root/owner-0"

    rc=0
    timeout -k 2s 15s "${clean[@]}" FORGE_SERVICE="$forge" bash "$here/start.sh" \
        --resume "$root" "$router" >"$run/blank-resume.log" 2>&1 || rc=$?
    [[ $rc == 1 && -z $(ls -A "$root/owner-0") ]] ||
        fail 'resume must refuse the blank slot and leave it empty'
    cmp "$roster" "$run/placement.before"

    new_pin=$(timeout -k 2s 20s "${clean[@]}" "$forge" prepare-member "$root/owner-0")
    [[ $new_pin =~ ^[0-9a-f]{64}$ && $new_pin != "$old_pin" ]]
    for slot in 0 1 2 3; do
        port=$((router + slot + 1))
        start "manual-$slot" "$port" FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 \
            "$forge" "$root/owner-$slot" "$port"
    done
    port_closed "$router"

    replace >"$run/replacement.receipt"
    {
        printf 'forge-disposable-sha256-v2 2\n%s %s\n' "$old_port" "$new_pin"
        sed -n '3,5p' "$run/placement.before"
        printf 'retired 0 %s\n' "$old_pin"
    } >"$run/placement.expected-body"
    body_hash=$(sha256sum <"$run/placement.expected-body")
    {
        cat "$run/placement.expected-body"
        printf 'sha256 %s\n' "${body_hash%% *}"
    } >"$run/placement.after"
    cmp "$roster" "$run/placement.after"
    new_hash=$(sha256sum <"$run/placement.after")
    grep -Fx "generation=2 roster_sha256=${new_hash%% *}" "$run/replacement.receipt"
    timeout -k 2s 15s "${clean[@]}" "$forge" disposable-capacity "$authority" --require-writable >"$run/after.capacity"
    for slot in 0 1 2 3; do stop "manual-$slot" "$((router + slot + 1))"; done

    launch --resume replaced
    build empty-slot affected --noremote_upload_local_results 0 1
    build refill both --remote_upload_local_results 1 1
    stop_launcher replaced

    # An exact retry after refill must return the same receipt and preserve the roster.
    replace >"$run/replacement.retry"
    cmp "$run/replacement.receipt" "$run/replacement.retry"
    cmp "$roster" "$run/placement.after"
    launch --resume cold
    build cold-hit both --noremote_upload_local_results 2 0
    cmp "$run/seed.outputs.tsv" "$run/cold-hit.outputs.tsv"
    stop_launcher cold
    printf 'FORGE_DISPOSABLE_REPLACE_PASS generation=2 evidence=%s\n' "$run"
}
