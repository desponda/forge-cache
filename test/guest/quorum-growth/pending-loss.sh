#!/bin/sh
# Sourced by run.sh in a disposable loopback or ten-guest control guest.
# run.sh owns the local processes, deadlines and cleanup.

loss_status() {
    launch "$1" 4096 /host/forge-service "${prefix}"quorum-status "$config"
    complete "$1" 15 4096
    [ "$(line_count "$out/$1.out")" = 1 ] || fail "wrong number of status rows at $1"
}

loss_probe() {
    phase=$1
    shift
    loss_job=loss-$phase
    if [ "$phase" = final ]; then loss_job=loss-final-probe; fi
    launch "$loss_job" 4096 /host/quorum-growth-probe pending-loss "$phase" "$loss_order" \
        "$router_a" "$router_b" "$out/loss-before.out" "$@"
    complete "$loss_job" 105 4096
    receipt=$out/$loss_job.out
    loss_protocol=${loss_order#guest-}
    [ "$(line_count "$receipt")" = 1 ] &&
        grep -F '"schema":"forge-quorum-growth-probe-v1"' "$receipt" |
        grep -F '"mode":"pending-loss"' | grep -F "\"phase\":\"$phase\"" |
        grep -F "\"first_protocol\":\"${loss_protocol%-first}\"" |
        grep -E "\"pending_revision\":$pending_revision[,}]" |
        grep -F '"passed":true' >/dev/null || fail "missing $phase receipt"
    case "$phase" in
        continue|audit)
            grep -Eq "\"active_revision\":$active_revision[,}]" "$receipt" ||
                fail "changed abort revision at $phase"
            ;;
        final)
            grep -E "\"committed_revision\":$committed_revision[,}]" "$receipt" |
                grep -E '"verified_routes":14[,}]' |
                grep -E '"verified_write_statuses":14[,}]' >/dev/null ||
                fail 'final checks disagree with committed CONFIG or expected coverage'
            ;;
    esac
    mark "pending_loss order=$loss_order phase=$phase"
}

reopen_owner() {
    port=$((19100 + $1))
    launch "owner-$1-restored" 16384 env FORGE_PREFILL_SOURCE=1 FORGE_REQUIRE_EXISTING_STORE=1 \
        FORGE_MAX_BYTES=67108864 FORGE_MAX_OBJECTS=1024 FORGE_MAX_PARTS=4096 \
        /host/forge-service "/data/owner-$1" "$port"
    listener "owner-$1-restored" "$port"
}

loss_fence_config() {
    [ -s "$out/$1.bin" ] && [ "$(wc -c <"$out/$1.bin")" -le 4096 ] ||
        fail "missing guest CONFIG at $1"
    outage_config_value=$(base64 <"$out/$1.bin") || fail "cannot encode guest CONFIG at $1"
    outage_config_value=$(printf '%s' "$outage_config_value" | tr -d '\n')
}

loss_disconnect_guests() {
    loss_fence_config route-pending
    outage_control_fence before 1 2 3
    awk '
        NR == 1 { cluster = $1 }
        NF != 2 || $1 != cluster || seen[$2]++ { bad = 1 }
        END { exit !(NR == 3 && !bad) }
    ' "$out/guest-fault-voter-1.identity" "$out/guest-fault-voter-2.identity" \
        "$out/guest-fault-voter-3.identity" || fail 'expected three distinct guest voters in one cluster'
    outage_control_request offline 0 25
    outage_control_fence disconnected 1 2
    outage_control_state=offline
    mark 'fault_pair_disconnected owner=6 voter=3'
}

loss_require_marker_count() {
    outage_scan /host
    [ "$outage_count" = "$1" ] && [ "$outage_stop" = 0 ] ||
        fail "unexpected guest outage state at $2"
}

pending_loss() {
    if [ "$remote" = 1 ]; then mark "pending_loss_start order=$loss_order"; fi
    probe seed seed 255 1
    launch prepare 4096 /host/forge-service "${prefix}"quorum-prepare "$config" 1 1 "$target_triple"
    complete prepare 30 4096
    snapshot_config route-pending
    route_pins route-pending pending
    pending_revision=$(cat "$out/route-pending.revision")
    [ "$(line_count "$out/prepare.out")" = 1 ] &&
        grep -Fx "state=copying generation=1 weight=1 revision=$pending_revision" "$out/prepare.out" >/dev/null ||
        fail 'prepare acknowledgement disagrees with CONFIG'
    # No operator abort and no worker. The first upload must recover before
    # any further writes can supply copies or change the failure evidence.
    if [ "$remote" = 1 ]; then
        loss_disconnect_guests
    else
        stop_server owner-5 KILL 137
    fi
    loss_status loss-before
    loss_probe trigger
    loss_status loss-trigger-status
    snapshot_config route-aborted
    active_revision=$(cat "$out/route-aborted.revision")
    [ "$active_revision" -gt "$pending_revision" ] || fail 'abort did not advance CONFIG'
    loss_probe continue "$out/loss-trigger-status.out"
    loss_status loss-written

    # Keep the failed destination offline through the independent readback.
    # The loopback case also restarts its original owner processes.
    stop_server router-a-initial KILL 137
    stop_server router-b-initial KILL 137
    if [ "$remote" = 0 ]; then
        for slot in 1 2 3; do stop_server "owner-$slot" KILL 137; done
        for slot in 1 2 3; do reopen_owner "$slot"; done
    fi
    start_router router-a-restored "$router_a"
    start_router router-b-restored "$router_b"
    loss_status loss-reopened
    snapshot_config route-reopened
    cmp -s "$out/route-reopened.bin" "$out/route-aborted.bin" &&
        cmp -s "$out/route-reopened.revision" "$out/route-aborted.revision" ||
        fail 'original route changed between trigger and audit'
    [ "$(sha256sum "$config" | awk '{print $1}')" = "$base" ] || fail 'bootstrap changed'
    cmp -s "$out/loss-written.out" "$out/loss-reopened.out" || fail 'reopen changed catalog status'
    loss_probe audit "$out/loss-reopened.out"
    original_ids=$(head -n 1 "$out/bootstrap.pins")
    grep -F "\"source_owner_ids\":[$original_ids]" "$receipt" |
        grep -F "\"source_audit\":\"${prefix}direct\"" |
        grep -E '"source_copies":21[,}]' >/dev/null ||
        fail 'reopened source pins, coverage or revision changed'

    # An aborted destination may already hold bytes. Restore the same owner
    # and repeat the append on the running routers, then verify the new copies.
    if [ "$remote" = 1 ]; then
        restore_owner
        loss_fence_config route-aborted
        outage_control_fence owner-rejoined 1 2
        loss_require_marker_count 4 grow
    else
        reopen_owner 5
    fi
    launch loss-grow 16384 /host/forge-service "${prefix}"quorum-grow "$config" 1 1 "$target_triple"
    complete loss-grow 120 16384
    abort_count=0100000000000000
    snapshot_config route-committed
    route_pins route-committed committed
    committed_revision=$(cat "$out/route-committed.revision")
    [ "$committed_revision" -gt "$active_revision" ] ||
        fail 'growth did not advance CONFIG after abort'
    [ "$(sed -n '1,2p' "$out/route-pending.pins")" = "$(sed -n '1,2p' "$out/route-committed.pins")" ] ||
        fail 'retry changed the owner pins'
    direct_probe direct-all 255 7 7
    probe verify-seed verify 255 1
    loss_status loss-final
    loss_probe final "$out/loss-final.out"
    if [ "$remote" = 1 ]; then
        loss_fence_config route-committed
        outage_control_fence committed 1 2
        loss_require_marker_count 4 audit
        mark 'pending_loss_verified source=21 destination=21 routes=14 write_statuses=14 voters=2'
        restore_voter
        snapshot_config route-restored
        cmp -s "$out/route-restored.bin" "$out/route-committed.bin" &&
            cmp -s "$out/route-restored.revision" "$out/route-committed.revision" ||
            fail 'CONFIG changed during guest voter rejoin'
    fi

    stop_server router-a-restored TERM 0
    stop_server router-b-restored TERM 0
    if [ "$remote" = 0 ]; then
        for label in 1-restored 2-restored 3-restored 4 5-restored 6; do stop_server "owner-$label" TERM 0; done
        for slot in 1 2 3; do
            running "voter-$slot" || fail "voter $slot exited before shutdown"
            kill -TERM "$running_pid"
        done
        for slot in 1 2 3; do
            collect "voter-$slot" 18 16384
            case "$collected" in 0|143) ;; *) fail "voter $slot exit $collected after TERM";; esac
        done
    fi
    mark "pending_loss_complete order=$loss_order objects=7 source=21 destination=21 generation=2"
}
