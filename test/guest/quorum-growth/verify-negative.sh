#!/bin/sh
# Source in the strict loopback runner after worker_status is defined and
# the 160-ID cohort and prepared CONFIG are recorded. The caller owns
# final shutdown. Owners 4 through 6 return as owner-{4,5,6}-verified.

verify_negative_empty_targets() {
    for verify_slot in 4 5 6; do
        verify_segment=/data/owner-$verify_slot/payload.v1.seg
        [ -f "$verify_segment" ] && [ ! -L "$verify_segment" ] && [ ! -s "$verify_segment" ] ||
            fail "owner $verify_slot has unexpected payload after $1"
    done
}

verify_negative_claim() {
    # The successful worker's claim remains in the row after activation.
    # Read it directly to avoid racing a short-lived copying status.
    launch "$1" 4096 /host/etcdctl --endpoints="http://$first_voter:19201" \
        --dial-timeout=1s --command-timeout=3s --write-out=json \
        get /forge/v1/worker --consistency=l --limit=2
    complete "$1" 5 4096
    awk '
        NR == 1 && /"count":[[:space:]]*1[,}]/ && !/"more":[[:space:]]*true/ &&
            /"key":[[:space:]]*"L2ZvcmdlL3YxL3dvcmtlcg=="/ {
            pattern = "\"mod_revision\"[[:space:]]*:[[:space:]]*[1-9][0-9]*[,}]"
            if (!match($0, pattern) || substr($0, RSTART + RLENGTH) ~ pattern) next
            field = substr($0, RSTART, RLENGTH)
            sub(/^[^:]*:[[:space:]]*/, "", field)
            sub(/[,}]$/, "", field)
            if (length(field) <= 15) revision = field
        }
        END { if (NR != 1 || revision == "") exit 1; print revision }
    ' "$out/$1.out" >"$out/$1.revision" || fail "invalid worker claim at $1"
}

verify_negative() {
    [ "$#" -eq 0 ] && [ "$remote" = 0 ] && [ "$repair" = 0 ] &&
        [ "$abort_count" = 0200000000000000 ] ||
        fail 'negative worker verification requires the strict loopback prepare'
    verify_negative_empty_targets prepare
    # ID 44 moves to group 1. A valid pinned owner 4 must report a CAS
    # miss before the worker runs, ruling out an unreachable destination.
    launch_direct verifier-target-empty 44 1
    collect verifier-target-empty 6 4096
    require_absent verifier-target-empty 44
    grep -Fq 'direct ID 44 group 1: owner 19104 BatchReadBlobs item status 5: ' \
        "$out/verifier-target-empty.err" || fail 'owner 4 did not serve the expected CAS miss'

    launch verifier-unsupported 16384 env FORGE_LOCAL_VERIFY=1 FORGE_PREFILL_MIB_PER_SECOND=4 \
        /host/forge-service quorum-grow "$config" 1 1 "$target_triple"
    collect verifier-unsupported 15 16384
    [ "$collected" -eq 1 ] && [ ! -s "$out/verifier-unsupported.out" ] &&
        grep -Fq 'code: Unimplemented' "$out/verifier-unsupported.err" ||
        fail 'opt-in worker did not refuse the missing owner verifier'
    worker_status verifier-failed-status
    verify_failed_claim=$live_worker
    verify_negative_claim verifier-failed-claim
    [ "$(cat "$out/verifier-failed-claim.revision")" = "$verify_failed_claim" ] &&
        [ "$verify_failed_claim" -gt "$(cat "$out/route-pending.revision")" ] ||
        fail 'failed worker claim was not retained under the prepare'
    snapshot_config verifier-refused-route
    require_pending verifier-refused-route
    verify_negative_empty_targets refusal
    probe verifier-active-read verify 0 160
    mark "verifier_refused owner=4 worker_revision=$verify_failed_claim verified=160"

    for verify_slot in 4 5 6; do
        stop_server "owner-$verify_slot" TERM 0
        verify_port=$((19100 + verify_slot))
        launch "owner-$verify_slot-verified" 16384 env FORGE_LOCAL_VERIFY=1 \
            FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 FORGE_MAX_BYTES=67108864 \
            FORGE_MAX_OBJECTS=1024 FORGE_MAX_PARTS=4096 \
            /host/forge-service "/data/owner-$verify_slot" "$verify_port"
        listener "owner-$verify_slot-verified" "$verify_port"
    done
    verify_negative_empty_targets strict-reopen
    snapshot_config verifier-reopened-route
    require_pending verifier-reopened-route

    launch verifier-resume 16384 env FORGE_LOCAL_VERIFY=1 FORGE_PREFILL_MIB_PER_SECOND=4 \
        /host/forge-service quorum-resume "$config" 1 1 "$target_triple" "$verify_failed_claim"
    complete verifier-resume 120 16384
    [ "$(line_count "$out/verifier-resume.out")" = 1 ] &&
        grep -Fxq 'state=active generation=2 covered=160 scanned=160 moving=84 logical_bytes=11010048' \
            "$out/verifier-resume.out" || fail 'wrong verifier resume coverage'
    snapshot_config route-committed
    route_pins route-committed committed
    [ "$(sed -n '1,2p' "$out/route-pending.pins")" = "$(sed -n '1,2p' "$out/route-committed.pins")" ] ||
        fail 'verifier resume changed the prepared owner pins'
    verify_negative_claim verifier-resumed-claim
    verify_resumed_claim=$(cat "$out/verifier-resumed-claim.revision")
    [ "$verify_resumed_claim" -gt "$verify_failed_claim" ] &&
        [ "$(cat "$out/route-committed.revision")" -gt "$verify_resumed_claim" ] ||
        fail 'activation did not follow a fresh takeover claim'
    probe verifier-routed verify 0 160
    direct_probe verifier-direct 0 160 84
    mark "verifier_resumed previous=$verify_failed_claim current=$verify_resumed_claim verified=160 copies=480"
}
