#!/bin/sh
# Source after /host/debt.sh and /host/live-repair.sh in the controller's
# live-repair arm, then call bazel_live_repair_controller. With the selector
# absent, call the stock controller. Keep its initial status and final checks.
#
# Seal the selector and this wrapper, bazel-hit.sh, bazel-pins, bazel-input.bin,
# bazel-linux-arm64 and bazel-rootfs.tgz in a separate disposable trial stage.
# Keep the existing live-repair guest settings and all 12 role assignments.
# Use independent clones from the verified stopped reopen. Allow at least
# 512 MiB free on controller ext4 before prepare and 96 MiB between builds.
# Run only the fixed offline Bazel fixture. Preserve /data/bazel-hit evidence.
#
# First trial wiring (host and guest launchers must opt in together):
# - Keep the original warm-report, relay-drain, same-disk/pin and final direct
#   owner checks. Validate prepare/preflight/seed/catalog/warm before cut.
#   Gate rejoin on the outage receipt AND normal verified debt status below.
#   Accept the repaired Bazel hit only after the original final direct proof.
#   Authorize stop only after the repaired hit and DUAL_CONTROL_COMPLETE.
# - Verify each DUAL_BAZEL receipt on the same controller boot, stage order,
#   endpoints and runner counts below, exact artifact/size, and a single
#   unchanged generation-2 CONFIG and artifact receipt revision. Validate
#   DUAL_BAZEL_CATALOG against the sealed stage and unchanged placement.
#   The status reports after the degraded write have 2 actions and exactly
#   objects_after_seed+1 objects. The cold status still has 1 and 4.
# - Allow at most 125 additional seconds for the outage probe. Start the
#   rejoin clock at the degraded report/ack as before. The host and Rust
#   marker wait need 193 s (68+125); the Rust client total needs 300 s
#   (175+125). The controller uses respective bounds of 190 and 301.
#   Preserve the held-read and individual RPC deadlines.
# - Use a 980 s pilot host and outer runner watchdog with a 950 s guest
#   controller deadline. Budget before the cut includes up to 475 s for
#   prepare/preflight/seed/warm alone. The router cut wait needs 610 s,
#   route reopen 325 s from cut and the final stop wait the pilot budget.
#   Owner and voter supervision also allows 950 s on this selector.
#   The relay binary needs an opt-in 980 s process limit and 325 s session
#   limit to carry the held client across the outage. A shell wait cannot
#   extend those internal limits. Keep the stock 300 s and 90 s limits.
#
# Evidence order on stdout:
#   prepare, preflight, seed, DUAL_BAZEL_CATALOG, warm, stock warm report,
#   stock degraded report, outage, stock debt status, stock repaired status,
#   stock final report, repaired, then the outer controller terminal evidence.

bazel_repair_selector() {
    [ "$phase" = live-repair ] &&
        [ -f /host/bazel-live-repair-plan ] && [ ! -L /host/bazel-live-repair-plan ] &&
        printf 'shared-large-bazel-live-repair-v1 owner=4\n' |
            cmp -s - /host/bazel-live-repair-plan || fail 'invalid Bazel live-repair selector'
    [ -f /host/bazel-hit.sh ] && [ ! -L /host/bazel-hit.sh ] &&
        [ -f /host/bazel-pins ] && [ ! -L /host/bazel-pins ] &&
        [ "$(wc -c </host/bazel-pins)" -eq 130 ] &&
        grep -Eq '^[0-9a-f]{64} [0-9a-f]{64}$' /host/bazel-pins ||
        fail 'invalid staged Bazel script or asset pins'
    IFS=' ' read -r bazel_binary_sha bazel_rootfs_sha </host/bazel-pins ||
        fail 'unterminated Bazel asset pins'
}

bazel_probe() {
    bazel_stage=$1 bazel_seconds=$2
    shift 2
    bazel_job=bazel-$bazel_stage
    [ "$((deadline-$(seconds)))" -gt "$((bazel_seconds+3))" ] ||
        fail "insufficient controller time for Bazel $bazel_stage"
    launch "$bazel_job" 1024 timeout -k 2 "$bazel_seconds" env DUAL_TOOLS_DIR="$growth_tools" \
        sh /host/bazel-hit.sh "$bazel_stage" "$@"
    complete "$bazel_job" "$((bazel_seconds+3))" 1024
    [ ! -s "$out/$bazel_job.err" ] && [ "$(wc -l <"$out/$bazel_job.out")" -eq 1 ] &&
        [ "$(tail -c 1 "$out/$bazel_job.out" | od -An -tx1 | tr -d ' ')" = 0a ] ||
        fail "invalid Bazel $bazel_stage framing"
    bazel_line=$(cat "$out/$bazel_job.out")
    bazel_prefix="DUAL_BAZEL stage=$bazel_stage boot=$boot"
    if [ "$bazel_stage" = prepare ]; then
        [ "$bazel_line" = "$bazel_prefix bazel_sha=$bazel_binary_sha rootfs_sha=$bazel_rootfs_sha" ] ||
            fail 'wrong Bazel prepare receipt'
    else
        case "$bazel_stage" in
            preflight) bazel_endpoint=none bazel_hits=0 bazel_route='generation=none placement_revision=none' ;;
            seed) bazel_endpoint=203.0.113.11:19000 bazel_hits=0 ;;
            outage) bazel_endpoint=203.0.113.11:19000 bazel_hits=1 ;;
            warm|repaired) bazel_endpoint=203.0.113.12:19000 bazel_hits=1 ;;
            *) fail 'unknown Bazel receipt stage';;
        esac
        if [ "$bazel_stage" != preflight ]; then bazel_route="generation=2 placement_revision=$rev"; fi
        bazel_prefix="$bazel_prefix endpoint=$bazel_endpoint hits=$bazel_hits local=$((1-bazel_hits)) sha256=34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3 size=16777253 $bazel_route"
        bazel_observed_receipt=$(awk -v prefix="$bazel_prefix" -v budget="$bazel_seconds" '
            index($0, prefix " receipt_revision=")==1 {
                n=split(substr($0,length(prefix)+2), fields, " ")
                if (n==4 && fields[1] ~ /^receipt_revision=(none|[1-9][0-9]*)$/ &&
                    fields[2] ~ /^free_with_base_kib=[0-9]+$/ && fields[3] ~ /^free_kib=[0-9]+$/ &&
                    fields[4] ~ /^elapsed_seconds=[0-9]+$/ &&
                    substr(fields[3],10)+0>=98304 && substr(fields[4],17)+0<=budget) {
                    print substr(fields[1],18); good=1
                }
            }
            END {exit !good}
        ' "$out/$bazel_job.out") || fail "wrong Bazel $bazel_stage receipt"
        case "$bazel_stage" in
            preflight) [ "$bazel_observed_receipt" = none ] || fail 'preflight used a remote receipt' ;;
            seed)
                case "$bazel_observed_receipt" in none|'') fail 'seed omitted artifact receipt';; esac
                bazel_artifact_receipt=$bazel_observed_receipt
                ;;
            *) [ "$bazel_observed_receipt" = "$bazel_artifact_receipt" ] || fail 'Bazel artifact receipt changed';;
        esac
    fi
    printf '%s\n' "$bazel_line"
}

# Exactly the stock status envelope, with the single additional ActionCache
# row and bounded auxiliary CAS receipts measured at seed.
bazel_status_read() {
    catalog "$1" status
    complete "$1" "$2" 4096
    bazel_status_prefix='{"aborts":0,"acks":2,"actions":2,"destination":null,"generation":2,"groups":[[19101,19102,19103],[19104,19105,19106]],"objects":'
    bazel_status_suffix=',"revision":'"$rev"',"state":"active","weight":null,"worker_revision":null}'
    [ "$(wc -l <"$out/$1.out")" -eq 1 ] || fail 'invalid Bazel catalog status framing'
    bazel_status=$(cat "$out/$1.out")
    if [ "$3" = seed ]; then
        case "$bazel_status" in
            "$bazel_status_prefix"[456]',"repairs":0'"$bazel_status_suffix")
                bazel_seed_objects=${bazel_status#"$bazel_status_prefix"}
                bazel_seed_objects=${bazel_seed_objects%%,*}
                ;;
            *) fail 'Bazel seed has unexpected catalog accounting';;
        esac
    else
        case "$bazel_status" in
            "$bazel_status_prefix$3"',"repairs":0'"$bazel_status_suffix") repair_pending=0 ;;
            "$bazel_status_prefix$3"',"repairs":1'"$bazel_status_suffix") repair_pending=1 ;;
            *) fail 'wrong Bazel repair status, catalog counters or placement';;
        esac
    fi
}

# The sealed count and all queue rows come from one linearizable range.
# Check the uploaded blob receipt at that revision, including its seal.
bazel_repair_check_ticket() {
    repair_tag=$1 repair_expected=$2 repair_evidence=$out/$1-ledger
    repair_blob=d2c8f26704626120a51e1ed82fbe08a10682198cf2d69412d88e08cde7758afc0000000001000025
    bazel_receipt_limit=$((bazel_post_write_objects+1))
    mkdir "$repair_evidence"
    debt_expect_pair 2f666f7267652f76312f64656274 "$(printf '%016x' "$repair_expected")" "$repair_evidence" \
        >"$repair_evidence/queue.expected" || fail 'could not encode sealed debt count'
    if [ "$repair_expected" = 1 ]; then
        debt_expect_pair "2f666f7267652f76312f642f$repair_blob" "$base" "$repair_evidence" \
             >>"$repair_evidence/queue.expected" || fail 'could not encode exact repair ticket'
    fi
    debt_expect_pair "2f666f7267652f76312f622f$repair_blob" "$base" "$repair_evidence" \
        >"$repair_evidence/blob.expected" || fail 'could not encode exact repair blob'
    launch "$repair_tag-queue" 8192 /host/etcdctl --endpoints="$endpoints" --dial-timeout=1s \
        --command-timeout=4s --write-out=json get /forge/v1/d --prefix --consistency=l --limit=3
    complete "$repair_tag-queue" 6 8192
    debt_range_rows "$out/$repair_tag-queue.out" 3 >"$repair_evidence/queue.rows" || fail 'invalid repair queue range'
    repair_ledger_rev=$(head -n 1 "$repair_evidence/queue.rows")
    awk 'NR>1 { print $1, $2 }' "$repair_evidence/queue.rows" | sort >"$repair_evidence/queue.actual"
    sort "$repair_evidence/queue.expected" >"$repair_evidence/queue.sorted"
    cmp -s "$repair_evidence/queue.actual" "$repair_evidence/queue.sorted" || fail 'wrong sealed repair count or ticket'

    # The immutable receipt must keep its publication revision after repair.
    if [ "$repair_expected" = 1 ]; then
        repair_ticket_key=$(awk 'NR==2 {print $1}' "$repair_evidence/queue.expected")
        repair_publication_rev=$(awk -v ticket="$repair_ticket_key" '
            $1==ticket && $3==$4 && $5==1 {print $4; seen++}
            END {if (seen!=1) exit 1}
        ' "$repair_evidence/queue.rows") || fail 'repair ticket is not a fresh immutable row'
    fi
    [ -n "${repair_publication_rev:-}" ] || fail 'missing upload publication revision'
    launch "$repair_tag-receipts" 8192 /host/etcdctl --endpoints="$endpoints" --dial-timeout=1s \
        --command-timeout=4s --write-out=json get /forge/v1/b/ --prefix --consistency=l \
        --limit="$bazel_receipt_limit" --rev="$repair_ledger_rev"
    complete "$repair_tag-receipts" 6 8192
    debt_range_rows "$out/$repair_tag-receipts.out" "$bazel_receipt_limit" >"$repair_evidence/blob.rows" || fail 'invalid repair receipt range'
    awk -v lines="$bazel_receipt_limit" -v rev="$repair_ledger_rev" -v publication="$repair_publication_rev" '
        NR==1 {key=$1; value=$2; next}
        FNR==1 {if ($1+0<rev+0) bad=1; next}
        $1==key {
            if ($2!=value || $3!=$4 || $4+0>rev+0 || $5!=1 || $4!=publication) bad=1
            seen++
        }
        END {exit (bad || seen!=1 || FNR!=lines)}
    ' "$repair_evidence/blob.expected" "$repair_evidence/blob.rows" || fail 'wrong sealed immutable upload receipt'
    mark "live_repair_debt verified=$repair_expected receipts=$bazel_post_write_objects ledger_revision=$repair_ledger_rev"
}

bazel_live_repair_controller() {
    bazel_repair_selector
    for repair_marker in owner4-cut owner4-routes-closed owner4-rejoined owner4-routes-ready owner4-repair-complete; do
        ! repair_marker_seen "$repair_marker" || fail "stale $repair_marker"
    done
    bazel_probe prepare 75 "$bazel_binary_sha" "$bazel_rootfs_sha"
    bazel_probe preflight 150
    bazel_probe seed 125
    repair_cut_unchanged bazel-seed-cut
    bazel_status_read bazel-seed-status 8 seed
    bazel_post_write_objects=$((bazel_seed_objects+1))
    printf 'DUAL_BAZEL_CATALOG boot=%s generation=2 placement_revision=%s actions=2 objects_after_seed=%s\n' \
        "$boot" "$rev" "$bazel_seed_objects"
    bazel_probe warm 125
    bazel_status_read bazel-warm-status 8 "$bazel_seed_objects"
    cmp -s "$out/bazel-seed-status.out" "$out/bazel-warm-status.out" ||
        fail 'warm hit changed catalog status'
    repair_raw=$out/large-live-repair.out
    repair_sample=$out/repair-client.sample
    repair_prefix=$out/repair-client.prefix
    : >"$repair_prefix"
    repair_lines=0
    repair_started=$(seconds)
    launch large-live-repair 16384 /host/client large-bazel-live-repair "$config" "$out/large-committed.bin"
    repair_wait_gate read-prefixes "$((repair_started+52))"
    ! repair_marker_seen owner4-cut && ! repair_marker_seen owner4-routes-closed ||
        fail 'owner cut before warm report'
    repair_report 1 large-repair-warm

    repair_wait_gate degraded-ack "$((repair_started+104))"
    repair_rejoin_end=$(($(seconds)+190))
    repair_guest_deadline=$deadline
    if [ "$repair_rejoin_end" -lt "$deadline" ]; then deadline=$repair_rejoin_end; fi
    bounded_marker owner4-cut 1
    bounded_marker owner4-routes-closed 1
    ! repair_marker_seen owner4-rejoined && ! repair_marker_seen owner4-routes-ready ||
        fail 'owner rejoined before debt evidence'
    repair_report 2 large-repair-degraded
    repair_cut_unchanged large-debt-cut
    bazel_repair_check_ticket live-debt 1
    bazel_status_read large-debt-status 8 "$bazel_post_write_objects"
    [ "$repair_pending" = 1 ] || fail 'degraded acknowledgement has no repair debt'
    # This report is the stock host restart authorization. Hold it back
    # until the Bazel hit is recorded and the original outage still holds.
    bazel_probe outage 125
    repair_cut_unchanged bazel-outage-cut
    bazel_degraded_publication=$repair_publication_rev
    bazel_repair_check_ticket bazel-outage-debt 1
    [ "$repair_publication_rev" = "$bazel_degraded_publication" ] || fail 'outage repair ticket changed'
    bazel_status_read bazel-outage-status 8 "$bazel_post_write_objects"
    cmp -s "$out/large-debt-status.out" "$out/bazel-outage-status.out" &&
        running large-live-repair && cmp -s "$repair_raw" "$repair_prefix" &&
        ! repair_marker_seen owner4-rejoined && ! repair_marker_seen owner4-routes-ready &&
        ! repair_marker_seen owner4-repair-complete || fail 'outage changed before rejoin authorization'
    [ "$(seconds)" -lt "$repair_rejoin_end" ] || fail 'outage proof exceeded the rejoin deadline'
    report large-debt-status

    repair_remaining=$((repair_rejoin_end-$(seconds)))
    [ "$repair_remaining" -gt 0 ] || fail 'repair deadline before routes ready'
    bounded_marker owner4-routes-ready "$repair_remaining"
    bounded_marker owner4-rejoined 1
    repair_poll=0
    while :; do
        repair_remaining=$((repair_rejoin_end-$(seconds)))
        [ "$repair_remaining" -gt 0 ] && running large-live-repair ||
            fail 'repair debt did not drain before the client deadline'
        cmp -s "$repair_raw" "$repair_prefix" && ! repair_marker_seen owner4-repair-complete ||
            fail 'client advanced before repair evidence'
        repair_poll=$((repair_poll+1))
        repair_budget=$repair_remaining
        if [ "$repair_budget" -gt 8 ]; then repair_budget=8; fi
        bazel_status_read "large-repair-poll-$repair_poll" "$repair_budget" "$bazel_post_write_objects"
        [ "$repair_pending" = 1 ] || break
        sleep .25
    done
    repair_cut_unchanged large-repaired-cut
    bazel_repair_check_ticket live-repaired 0
    cmp -s "$repair_raw" "$repair_prefix" && ! repair_marker_seen owner4-repair-complete ||
        fail 'client advanced before repaired status'
    [ "$(seconds)" -lt "$repair_rejoin_end" ] || fail 'repair proof exceeded its deadline'
    cp "$out/large-repair-poll-$repair_poll.out" "$out/large-repaired-status.out"
    report large-repaired-status
    deadline=$repair_guest_deadline

    bounded_marker owner4-repair-complete "$((repair_rejoin_end-$(seconds)+2))"
    repair_remaining=$((repair_started+301-$(seconds)))
    [ "$repair_remaining" -gt 0 ] || fail 'repair client completion deadline'
    complete large-live-repair "$repair_remaining" 16384
    repair_read_snapshot
    repair_report 3 large-repair-final
    bazel_probe repaired 125
    repair_cut_unchanged bazel-repaired-cut
    bazel_status_read bazel-repaired-status 8 "$bazel_post_write_objects"
    cmp -s "$out/large-repaired-status.out" "$out/bazel-repaired-status.out" ||
        fail 'repaired hit changed catalog status'
}
