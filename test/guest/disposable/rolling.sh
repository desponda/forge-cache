#!/bin/sh
# Sourced by run.sh. Receipts move between the independent roots via the host.

rolling_head() (
    # The phase is outside the hashed body. Prepare and activate must name
    # the same successor, with the genesis head as its exact predecessor.
    head=$(printf 'forge-disposable-roster-v1\n%s %s %s %s\n%s\n%s\n' \
        "$layout_sha" "$fleet_sha" "$1" "$2" "$3" "$4" | sha256sum)
    printf '%s\n' "${head%% *}"
)

rolling_report() {
    rolling_json=$(fleet_line "$1" 2048) || fail "invalid rolling receipt $1"
    if [ "$3" = 0 ]; then
        roll_cas=$cas_members roll_change=initial roll_head=$roll_original
        roll_parent=$fleet_zero roll_slot=null
    else
        roll_cas=$roll_members roll_change=replace roll_head=$roll_replaced
        roll_parent=$roll_original roll_slot=0
    fi
    # serde_json emits sorted keys. The roster order is the CAS slot order.
    roll_expected=$(printf '%s%s%s' \
        "{\"base_sha256\":\"$layout_sha\",\"cas\":[\"${roll_cas%%,*}\",\"${roll_cas#*,}\"],\"change\":\"$roll_change\"," \
        "\"fleet_sha256\":\"$fleet_sha\",\"generation\":$3,\"head_sha256\":\"$roll_head\",\"parent_sha256\":\"$roll_parent\"," \
        "\"phase\":\"$2\",\"proposal_root\":\"$roll_leader\",\"replaced_slot\":$roll_slot,\"root_id\":\"$4\"}")
    [ "$rolling_json" = "$roll_expected" ] || fail "unexpected rolling receipt $1"
}

rolling_replacement() {
    roll_lost=${cas_members%%,*}
    roll_members="$candidate,${cas_members#*,}"
    roll_replaced=$(rolling_head 1 "$roll_original" "replace 0 $roll_lost" "$roll_members")
}

rolling_verify() {
    fleet_reports_ready active-1 active-2
    fleet_cli verify verify "$roll_replaced" /host/active-1 /host/active-2 ||
        fail 'rolling verification failed'
    rolling_report "$out/fleet-verify.out" active 1 "$fleet_root_id"
    emit VERIFIED
    wait_marker all-active
    if [ "$slot" = 1 ]; then
        run_probe "$1"
        emit RESTORED
    fi
}

rolling_run() {
    roll_leader=$(printf '%s\n' "$fleet_a" "$fleet_b" | sort | head -n 1)
    if [ "$roll_leader" = "$fleet_a" ]; then roll_leader_slot=1; else roll_leader_slot=2; fi
    roll_original=$(rolling_head 0 "$fleet_zero" initial "$cas_members")
    if [ "$phase" = steady ]; then
        rolling_replacement
        fleet_cli steady status || fail 'rolling steady status failed'
        rolling_report "$out/fleet-steady.out" active 1 "$fleet_root_id"
        emit ACTIVE " json=$rolling_json"
        rolling_verify roll-steady
        return
    fi

    fleet_cli original status || fail 'rolling genesis status failed'
    rolling_report "$out/fleet-original.out" active 0 "$fleet_root_id"
    emit ORIGINAL " json=$rolling_json"
    fleet_reports_ready original-1 original-2
    rolling_report /host/original-1 active 0 "$fleet_a"
    rolling_report /host/original-2 active 0 "$fleet_b"
    if [ "$slot" = 1 ]; then
        if [ "$phase" = fresh ]; then run_probe roll-seed; else run_probe roll-reopen; fi
        emit CHECKED
    fi
    if [ "$phase" = fresh ]; then return; fi

    wait_marker cas0-cut
    wait_line "$out/relay.out" "RELAY_CLOSED slot=$slot"
    emit CLOSED
    wait_marker routes-closed
    if [ "$slot" = 1 ]; then
        run_probe roll-down
        emit DEGRADED
    fi
    wait_marker substitute

    rolling_replacement
    set -- /host/original-1 /host/original-2
    if [ "$slot" != "$roll_leader_slot" ]; then
        fleet_reports_ready "prepared-$roll_leader_slot"
        rolling_report "/host/prepared-$roll_leader_slot" prepared 1 "$roll_leader"
        set -- "$@" "/host/prepared-$roll_leader_slot"
    fi
    fleet_cli replace replace "$roll_original" 0 "${roll_lost#*=}" "$candidate" "$@" ||
        fail 'rolling replacement failed'
    rolling_report "$out/fleet-replace.out" prepared 1 "$fleet_root_id"
    emit PREPARED " json=$rolling_json"

    fleet_reports_ready prepared-1 prepared-2
    fleet_cli activate activate "$roll_replaced" /host/prepared-1 /host/prepared-2 ||
        fail 'rolling activation failed'
    rolling_report "$out/fleet-activate.out" active 1 "$fleet_root_id"
    emit ACTIVE " json=$rolling_json"

    rolling_verify roll-refill
}
