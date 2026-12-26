#!/bin/sh
# Sourced only by a router in the opt-in shared-large live-repair phase.
repair_relay_host=${repair_relay_host:-/host}

repair_relay_marker() {
    marker_path=$repair_relay_host/$1
    if [ ! -e "$marker_path" ] && [ ! -L "$marker_path" ]; then return 1; fi
    [ -f "$marker_path" ] && [ ! -L "$marker_path" ] && [ ! -s "$marker_path" ] ||
        fail "invalid repair marker $1"
    return 0
}

repair_relay_wait_marker() {
    marker_name=$1 marker_deadline=$2
    while ! repair_relay_marker "$marker_name"; do
        running relay || fail "relay exited before $marker_name"
        [ "$(seconds)" -lt "$marker_deadline" ] || fail "marker $marker_name deadline"
        sleep .05
    done
}

# Require the relay's exact owner-4 event sequence at each protocol boundary.
# Warm bytes are a lower bound on writes to this router from the live owner.
repair_relay_sample() {
    awk -v role="$role" -v stage="$1" '
        BEGIN {
            open = "LAB_RELAY_OWNER4 role=" role " state=open"
            closed = "LAB_RELAY_OWNER4 role=" role " state=closed"
            reopened = "LAB_RELAY_OWNER4 role=" role " state=reopened"
        }
        /^LAB_RELAY_OWNER4([[:space:]]|$)/ {
            count++
            if (count == 1 && $0 == open) { saw_open = 1; next }
            if (count == 2 && $1 == "LAB_RELAY_OWNER4" && $2 == "role=" role &&
                $3 == "state=warm" && NF == 4 && $4 ~ /^bytes=[1-9][0-9]*$/) {
                warm = substr($4, 7)
                if (length(warm) > 10 || warm + 0 < 1048576 ||
                    $0 != "LAB_RELAY_OWNER4 role=" role " state=warm bytes=" warm) bad = 1
                else saw_warm = 1
                next
            }
            if (count == 3 && saw_warm && $0 == closed) { saw_closed = 1; next }
            if (count == 4 && saw_closed && $0 == reopened) { saw_reopened = 1; next }
            bad = 1
        }
        END {
            if (bad || !saw_open) exit 1
            if (stage == "open" && count != 1) exit 1
            if (stage == "waiting" && (count > 2 || (count == 2 && !saw_warm))) exit 1
            if (stage == "closed" && count == 2 && saw_warm) exit 3
            if (stage == "closed" && (count != 3 || !saw_warm || !saw_closed)) exit 1
            if (stage == "reopened" &&
                (count != 4 || !saw_warm || !saw_closed || !saw_reopened)) exit 1
            if (saw_warm) print warm
        }
    ' "$out/relay.out"
}

repair_relay_start() {
    case "$DUAL_PROFILE:$DUAL_PHASE:$slot:$role" in
        shared-large-append-v1:live-repair:11:router-a|\
        shared-large-append-v1:live-repair:12:router-b) ;;
        *) fail 'invalid live-repair relay role' ;;
    esac
    for marker in owner4-cut owner4-routes-closed owner4-rejoined owner4-routes-ready owner4-repair-complete; do
        if repair_relay_marker "$marker"; then fail "stale $marker"; fi
    done
    launch relay 65536 /host/relay "$role" --owner4-repair
    expect_line relay "^LAB_RELAY_READY role=$role$" 8
    expect_line relay "^LAB_RELAY_OWNER4 role=$role state=open$" 5
    repair_relay_sample open >/dev/null || fail 'invalid initial repair relay evidence'
    printf 'DUAL_OWNER4_RELAY slot=%s boot=%s state=open\n' "$slot" "$boot"
}

repair_relay_cut() {
    cut_budget=115
    if [ "${DUAL_BAZEL_LIVE_REPAIR:-0}" = 1 ]; then cut_budget=610; fi
    cut_limit=$(($(seconds) + cut_budget))
    warm_reported=0
    while ! repair_relay_marker owner4-cut; do
        running relay || fail 'repair relay exited before owner cut'
        if ! warm_bytes=$(repair_relay_sample waiting); then
            repair_relay_marker owner4-cut && break
            fail 'invalid repair relay evidence before owner cut'
        fi
        if [ -n "$warm_bytes" ] && [ "$warm_reported" = 0 ]; then
            printf 'DUAL_OWNER4_RELAY slot=%s boot=%s state=warm bytes=%s\n' \
                "$slot" "$boot" "$warm_bytes"
            warm_reported=1
        fi
        [ "$(seconds)" -lt "$cut_limit" ] || fail 'live-repair owner cut deadline'
        sleep .05
    done
    # The marker can race the final warm sample. Re-read the complete closed
    # sequence so that a valid warm receipt is never lost at that boundary.
    # Only a complete open/warm prefix may wait for the relay to finish
    # draining. Reject bad order or duplicate records immediately.
    drain_limit=$(($(seconds) + 8))
    until warm_bytes=$(repair_relay_sample closed); do
        [ "$?" -eq 3 ] || fail 'invalid closed repair relay evidence'
        running relay || fail 'relay exited while draining'
        [ "$(seconds)" -lt "$drain_limit" ] || fail 'repair relay drain deadline'
        sleep .05
    done
    if [ "$warm_reported" = 0 ]; then
        [ -n "$warm_bytes" ] || fail 'owner cut preceded a warm relay witness'
        printf 'DUAL_OWNER4_RELAY slot=%s boot=%s state=warm bytes=%s\n' \
            "$slot" "$boot" "$warm_bytes"
    fi
    printf 'DUAL_OWNER4_RELAY slot=%s boot=%s state=closed\n' "$slot" "$boot"
}

repair_relay_reopen() {
    # Include the pre-ack time after the cut as well as the host's rejoin
    # interval. The Bazel pilot holds restart until its outage hit is verified.
    rejoin_budget=200
    if [ "${DUAL_BAZEL_LIVE_REPAIR:-0}" = 1 ]; then rejoin_budget=325; fi
    rejoin_deadline=$(($(seconds) + rejoin_budget))
    repair_relay_wait_marker owner4-routes-closed "$rejoin_deadline"
    repair_relay_wait_marker owner4-rejoined "$rejoin_deadline"
    remaining=$((rejoin_deadline - $(seconds)))
    [ "$remaining" -gt 0 ] || fail 'owner4 relay reopen deadline'
    expect_line relay "^LAB_RELAY_OWNER4 role=$role state=reopened$" "$remaining"
    repair_relay_sample reopened >/dev/null || fail 'invalid reopened repair relay evidence'
    printf 'DUAL_OWNER4_RELAY slot=%s boot=%s state=reopened\n' "$slot" "$boot"
    repair_relay_wait_marker owner4-routes-ready "$rejoin_deadline"
    running relay || fail 'repair relay exited after owner rejoin'
    repair_relay_sample reopened >/dev/null || fail 'repair relay evidence changed after rejoin'
}
