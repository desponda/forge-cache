#!/bin/sh
# Source as /host/traffic-trial.sh in run.sh after verify-pending. Call
# growth_traffic_trial and exit the fresh control run on success. Leave
# the usual recovery scenario in place when /host/traffic-plan is absent.
#
# Run four fresh disposable ten-guest labs with identical binaries, settings,
# seed corpus and network. Stage traffic.sh and regular traffic-before and
# traffic-after marker files in /host. In each lab put one line in traffic-plan:
# initial 0, initial 1, present 0, or present 1.
# Use a verifier-capable guest-owner binary and enable it on all three target
# owners in BOTH modes. Do not start other clients until CONTROL_COMPLETE.
# Run only the fresh phase and stop owner/voter guests through the usual host
# shutdown protocol. Preserve grow.out, snapshots, timeline, and direct audit.
# Control network 1 RX is the destination response path and TX is the request
# path. Compare 0 vs 1 within each cohort. The streamed checks in each healthy
# cohort carry 3*11010048 payload bytes back; only initial needs source reads
# and uploads. The NIC deltas include non-payload traffic and cannot count RPCs.

growth_traffic_delta() {
    # Use only the control NICs to avoid double-counting each link. Bound
    # counters below 10^15 so subtraction is exact even in double-based awk.
    awk -v cohort="$1" -v verify="$2" '
        function field(i, name, pattern, value) {
            if (index($i, name "=") != 1) { bad=1; return "" }
            value=substr($i, length(name)+2)
            if (value !~ pattern) bad=1
            return value
        }
        FNR==1 { part++ }
        {
            if (FNR>3 || NF!=17 || $1!="QUORUM_TRAFFIC" || $3!="phase=fresh" ||
                $4!="guest=1" || $5!="role=control" || $6!="slot=1" ||
                $2!=(part==1 ? "marker=traffic-before" : "marker=traffic-after")) {
                bad=1; next
            }
            net=field(8, "network", "^[0-2]$")
            if (seen[part,net]++ || $10!="mac=02:46:43:00:01:0" net) bad=1
            boot=field(7, "boot", "^[0-9a-f-]+$")
            iface=field(9, "iface", "^eth[0-2]$")
            field(11, "ifindex", "^[1-9][0-9]*$")
            key=boot ":" iface ":" $10 ":" $11
            if (part==1) identity[net]=key
            else if (identity[net]!=key) bad=1
            for (i=13; i<=16; i++) {
                name=(i==13 ? "rx_bytes" : i==14 ? "tx_bytes" : i==15 ? "rx_packets" : "tx_packets")
                val=field(i+1, name, "^[0-9]+$")
                if (length(val)>15) bad=1
                if (part==1) base[net,i]=val+0
                else if (val+0<base[net,i]) bad=1
                else delta[net,i]=val-base[net,i]
            }
        }
        END {
            if (bad || part!=2 || NR!=6) exit 1
            for (net=0; net<3; net++) if (!seen[1,net] || !seen[2,net]) exit 1
            for (net=0; net<3; net++)
                printf "QUORUM_TRAFFIC_DELTA cohort=%s local_verify=%s network=%d rx_bytes=%.0f tx_bytes=%.0f rx_packets=%.0f tx_packets=%.0f\n", cohort, verify, net, delta[net,13], delta[net,14], delta[net,15], delta[net,16]
        }' "$3" "$4"
}

growth_traffic_trial() {
    [ "$remote" = 1 ] && [ -f /host/traffic-plan ] && [ ! -L /host/traffic-plan ] &&
        [ "$(wc -c </host/traffic-plan)" -eq 10 ] || fail 'expected a guest traffic plan'
    [ "$(line_count /host/traffic-plan)" -eq 1 ] || fail 'expected one traffic plan line'
    IFS=' ' read -r traffic_cohort traffic_verify </host/traffic-plan || fail 'cannot read traffic plan'
    case "$traffic_cohort:$traffic_verify" in
        initial:[01]|present:[01]) ;;
        *) fail 'invalid traffic plan' ;;
    esac

    if [ "$traffic_cohort" = present ]; then
        # Replay the immutable fixtures under prepare, then audit every
        # destination byte and pin before the measurement begins.
        probe traffic-prestage restage 0 160
        launch_direct traffic-prestaged 0 160
        complete traffic-prestaged 120 4096
        direct_receipt traffic-prestaged 0 160 84 route-pending
    else
        # Fresh target stores and no writes since prepare are the empty
        # starting condition. A direct miss on this moving seed checks it.
        launch_direct traffic-empty 105 1
        collect traffic-empty 6 4096
        require_absent traffic-empty 105
    fi
    snapshot_config traffic-pending
    require_pending traffic-pending
    mark "traffic_worker_ready cohort=$traffic_cohort local_verify=$traffic_verify rate_mib=4"
    sh /host/traffic.sh traffic-before >"$out/traffic-before.nic" || fail 'missing before snapshot'
    mark 'traffic_worker_start'
    launch grow 16384 env FORGE_LOCAL_VERIFY="$traffic_verify" FORGE_PREFILL_MIB_PER_SECOND=4 \
        /host/forge-service guest-quorum-grow "$config" 1 1 "$target_triple"
    complete grow 120 16384
    mark 'traffic_worker_done'
    sh /host/traffic.sh traffic-after >"$out/traffic-after.nic" || fail 'missing after snapshot'

    [ "$(line_count "$out/grow.out")" -eq 1 ] && grep -Fxq \
        'state=active generation=2 covered=160 scanned=160 moving=84 logical_bytes=11010048' \
        "$out/grow.out" || fail 'worker did not report the exact traffic corpus'
    snapshot_config route-committed
    route_pins route-committed committed
    [ "$(cat "$out/route-committed.revision")" -gt "$(cat "$out/route-pending.revision")" ] &&
        [ "$(sed -n '1,2p' "$out/route-committed.pins")" = "$(sed -n '1,2p' "$out/route-pending.pins")" ] ||
        fail 'traffic trial placement did not commit the pinned successor'
    probe traffic-postflight verify 0 160
    direct_probe traffic-direct 0 160 84
    stop_server router-a-pending TERM 0
    stop_server router-b-initial TERM 0
    growth_traffic_delta "$traffic_cohort" "$traffic_verify" \
        "$out/traffic-before.nic" "$out/traffic-after.nic" >"$out/traffic-deltas" ||
        fail 'invalid traffic snapshot pair'
    cat "$out/traffic-deltas"
    mark "traffic_trial_complete cohort=$traffic_cohort local_verify=$traffic_verify moving=84 logical_bytes=11010048"
}
