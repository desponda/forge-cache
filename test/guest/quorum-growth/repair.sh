#!/bin/sh
# Sourced by run.sh in a disposable control or loopback guest. Every control
# command is launched under the common output, time and process guards.

repair_status() {
    launch "$1" 4096 /host/forge-service "${prefix}"quorum-status "$config"
    complete "$1" 12 4096
    [ "$(line_count "$out/$1.out")" = 1 ] &&
        grep -F '"state":"active"' "$out/$1.out" |
        grep -E '"generation":2[,}]' | grep -E '"acks":2[,}]' |
        grep -E '"objects":9[,}]' | grep -E '"actions":9[,}]' |
        grep -F '"worker_revision":null' |
        grep -E "\"revision\":$route_revision[,}]" >/dev/null ||
        fail "wrong catalog status at $1"
    pending=$(sed -n 's/.*"repairs":\([0-9][0-9]*\)[,}].*/\1/p' "$out/$1.out")
    [ -n "$pending" ] && [ "$pending" -le 6 ] || fail "wrong repair count at $1"
}

repair_trial() {
    probe seed seed 255 1
    launch grow 4096 /host/forge-service "${prefix}"quorum-grow "$config" 1 1 "$target_triple"
    complete grow 60 4096
    snapshot_config route-committed
    route_pins route-committed committed
    route_revision=$(cat "$out/route-committed.revision")
    direct_probe direct-before 255 1 1

    disconnect_pair
    probe available verify 255 1
    # Disjoint lanes. Both clients require fresh digests, and each peer
    # verifies the other's published bytes and actions before acknowledging.
    if [ "$pooled" = 1 ]; then
        launch outage 131072 /host/quorum-growth-probe guest-pool outage
        complete outage 120 131072
        sh /host/outage-evidence.sh "$out/outage.out" pooled || fail 'pooled outage lane evidence'
    else
        launch outage 131072 /host/quorum-growth-probe outage "$router_a" "$router_b"
        complete outage 120 131072
        sh /host/outage-evidence.sh "$out/outage.out" || fail 'outage lane evidence'
    fi
    repair_status check-down
    [ "$pending" = 6 ] || fail 'expected exactly six outstanding repairs'
    mark 'outage_verified writes=8 actions=8 owed=6'
    check_debt outage-live 6
    if [ "$pooled" = 1 ]; then
        running router-pool || fail 'pool supervisor exited before worker fault'
        launch pool-respawn 4096 /host/quorum-growth-probe guest-pool "$pool_fault" "$running_pid" "$out/router-pool.err"
        complete pool-respawn 65 4096
        mark "pool_worker_respawned endpoint=127.0.0.1:$router_a"
        if [ "$pool_fault" = continuity ]; then
            mark "pool_continuity_verified endpoint=127.0.0.1:$router_a"
        fi
    else
        stop_server router-a-initial KILL 137
        stop_server router-b-initial KILL 137
        check_debt outage-stopped 6
        start_router router-a-reopen "$router_a"
        start_router router-b-reopen "$router_b"
    fi
    probe verify-degraded verify 255 9
    repair_status still-down
    [ "$pending" = 6 ] || fail 'a recovery attempt retired outstanding work'
    check_debt outage-restarted 6
    mark 'outage_reopened receipts=9 actions=9 owed=6'
    restore_owner
    # Keep the third voter down until a majority has acknowledged all
    # completions and a separate direct read verifies every replica.
    drain_start=$(seconds)
    drain_attempt=0
    last_pending=6
    while :; do
        drain_attempt=$((drain_attempt + 1))
        repair_status "drain-$drain_attempt"
        [ "$pending" -le "$last_pending" ] || fail 'queue increased without new uploads'
        last_pending=$pending
        [ "$pending" = 0 ] && break
        [ "$drain_attempt" -lt 90 ] && [ "$(seconds)" -lt "$((drain_start+45))" ] ||
            fail 'outstanding repair deadline'
        sleep .25
    done
    check_debt outage-repaired 0
    direct_probe direct-all 255 9 7
    mark 'outage_repaired copies=27 owed=0 voters=2'
    restore_voter
    repair_status active
    [ "$pending" = 0 ] || fail 'completed work reappeared on voter rejoin'
    check_debt outage-rejoined 0
    snapshot_config route-restored
    cmp -s "$out/route-restored.bin" "$out/route-committed.bin" &&
        cmp -s "$out/route-restored.revision" "$out/route-committed.revision" ||
        fail 'CONFIG changed during owner and voter recovery'
    probe verify-final verify 255 9
    if [ "$pooled" = 1 ]; then
        stop_server router-pool TERM 0 36
    else
        stop_server router-a-reopen TERM 0
        stop_server router-b-reopen TERM 0
    fi
    if [ "$remote" = 0 ]; then
        for label in owner-1 owner-2 owner-3 owner-4 owner-5 owner-6-rejoined; do
            stop_server "$label" TERM 0
        done
        for label in voter-1 voter-2 voter-3-rejoined; do
            running "$label" || fail "$label exited before shutdown"
            kill -TERM "$running_pid"
        done
        for label in voter-1 voter-2 voter-3-rejoined; do
            collect "$label" 18 16384
            case "$collected" in 0|143) ;; *) fail "$label exit $collected after TERM";; esac
            mark "stopped role=$label signal=TERM status=$collected"
        done
    fi
    mark 'outage_complete objects=9 actions=9 routes=18 copies=27 repaired=6 owed=0'
}
