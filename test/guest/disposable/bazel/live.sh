# Sourced by the nine-guest lab. Use the existing rolling CLI and host
# transfers. Only slot 1 activates before the client's mixed-view reads.
live_candidates() {
    wait_marker candidates data
    [ "$(wc -c </host/candidates)" -eq 142 ] || fail 'invalid candidate roster length'
    {
        IFS= read -r candidate1
        IFS= read -r candidate2
    } </host/candidates
    printf '%s\n' "$candidate1" | grep -Eq '^19103=[0-9a-f]{64}$' &&
        printf '%s\n' "$candidate2" | grep -Eq '^19104=[0-9a-f]{64}$' || fail 'invalid candidate pins'
}

live_head() {
    fleet_line "$1" 1024 |
        sed -n 's/^.*"head_sha256":"\([0-9a-f]\{64\}\)".*$/\1/p'
}

live_emit() {
    live_json=$(fleet_line "$out/fleet-$1.out" 1024) || fail 'invalid local rolling receipt'
    emit LIVE " generation=$generation state=$2 json=$live_json"
}

live_verified() {
    fleet_reports_ready "active-$generation-1" "active-$generation-2"
    live_active_head=$(live_head "/host/active-$generation-$slot")
    [ "${#live_active_head}" -eq 64 ] || fail 'missing active head'
    fleet_cli "verify-$generation" verify "$live_active_head"         "/host/active-$generation-1" "/host/active-$generation-2" || fail 'both active reports did not verify'
    cmp -s "$out/fleet-verify-$generation.out" "/host/active-$generation-$slot" ||
        fail 'verification changed local active report'
    emit LIVE_VERIFIED " generation=$generation"
    wait_marker "verified-$generation"
}

live_prepare_leader() (
    first=$(printf '%s\n' "$1" "$2" | LC_ALL=C sort | head -n 1)
    if [ "$first" = "$1" ]; then printf '1\n'; else printf '2\n'; fi
)

live_run_edge() {
    generation=0
    [ "$phase" != steady ] || generation=2
    fleet_cli initial status || fail 'rolling status failed'
    live_emit initial active
    live_verified
    [ "$phase" = restored ] || return 0

    leader=$(live_prepare_leader "$fleet_a" "$fleet_b") || fail 'cannot order proposal roots'
    for generation in 1 2; do
        prior=$((generation - 1))
        wait_marker "prepare-$generation"
        set -- "/host/active-$prior-1" "/host/active-$prior-2"
        if [ "$slot" != "$leader" ]; then
            fleet_reports_ready "prepared-$generation-$leader"
            set -- "$@" "/host/prepared-$generation-$leader"
        fi
        if [ "$generation" = 1 ]; then add=$candidate1; else add=$candidate2; fi
        fleet_cli "prepare-$generation" prepare "$live_active_head" "$add" "$@" || fail 'rolling prepare failed'
        live_emit "prepare-$generation" prepared
        fleet_reports_ready "prepared-$generation-1" "prepared-$generation-2"
        next=$(live_head "/host/prepared-$generation-$slot")
        [ "${#next}" -eq 64 ] && [ "$next" != "$live_active_head" ] || fail 'invalid successor head'
        if [ "$slot" = 2 ]; then
            wait_marker "finish-$generation"
            fleet_cli "before-activate-$generation" status || fail 'rolling follower status failed'
            cmp -s "$out/fleet-before-activate-$generation.out" "/host/prepared-$generation-2" ||
                fail 'follower did not remain prepared during the Bazel batch'
            fleet_reports_ready "active-$generation-1"
            set -- "/host/active-$generation-1" "/host/prepared-$generation-2"
        else
            set -- "/host/prepared-$generation-1" "/host/prepared-$generation-2"
        fi
        fleet_cli "activate-$generation" activate "$next" "$@" || fail 'rolling activation failed'
        live_emit "activate-$generation" active
        live_verified
    done
}
