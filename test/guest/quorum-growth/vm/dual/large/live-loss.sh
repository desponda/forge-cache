#!/bin/sh
# Sourced only for the independent live owner-4 loss phase.
live_loss_controller() {
    large_probe large-cold "$out/large-committed.bin" 22
    live_loss_held_stream
    large_probe large-disk-loss "$out/large-committed.bin" 19
    snapshot_config large-live-loss-cut
    cmp -s "$out/large-committed.bin" "$out/large-live-loss-cut.bin" &&
        cmp -s "$out/large-committed.revision" "$out/large-live-loss-cut.revision" ||
        fail 'live loss changed the retained CONFIG or revision'
    status_check large-live-loss-status active 2 4 "$rev"
}

# Check the fixed report shape before publishing any live transcript.
# The host checks the exact expected digests independently.
live_loss_stream_report() {
    [ "$(tail -c 1 "$2" | od -An -tx1 | tr -d ' ')" = 0a ] &&
        awk -F, -v verb="$1" '
            {
                warm = (verb == "large-live-warm")
                action = warm && NR == 4
                sidecar = !warm && NR == 2
                op = action ? "get_action" : "read"
                key = action ? "action" : sidecar ? "sidecar" : "file"
                size = action ? 89 : sidecar ? 97 : 16777253
                if (NF != 8 || $1 != "{\"verb\":\"" verb "\"" ||
                    $2 != "\"op\":\"" op "\"" || $3 != "\"via\":\"a\"" ||
                    $4 != "\"key\":\"" key "\"" || $5 !~ /^"sha256":"[0-9a-f]+"$/ ||
                    length($5) != 75 || $6 != "\"size\":" size ||
                    $7 != "\"pin\":null" || $8 != "\"code\":0}") bad = 1
            }
            END { exit (bad || NR != (verb == "large-live-warm" ? 4 : 2)) }
        ' "$2" || fail "invalid $1 report"
    printf 'DUAL_REPORT %s\n' "$1"
    cat "$2"
    printf 'DUAL_REPORT_END %s\n' "$1"
}

live_loss_owner_marker() {
    [ -e "/host/$1" ] || [ -L "/host/$1" ]
}

live_loss_held_marker() {
    held_marker_end=$(($(seconds) + $2))
    until live_loss_owner_marker "$1"; do
        if ! cmp -s "$held_prefix" "$held_output" || ! running large-live-stream; then
            # Both markers can land between the presence check and the
            # client's next read. Only that transition permits new output.
            if live_loss_owner_marker owner4-cut && live_loss_owner_marker owner4-routes-closed; then
                break
            fi
            fail 'held client changed or exited before both owner cut markers'
        fi
        [ "$(seconds)" -lt "$held_marker_end" ] || fail "marker $1 failed or exceeded its deadline"
        sleep .05
    done
    bounded_marker "$1" 1
}

live_loss_held_stream() {
    held_output=$out/large-live-stream.out
    held_prefix=$out/large-live-warm.out
    if live_loss_owner_marker owner4-cut || live_loss_owner_marker owner4-routes-closed; then
        fail 'stale owner cut marker before held client'
    fi
    held_started=$(seconds)
    launch large-live-stream 16384 /host/client large-live-stream "$config" "$out/large-committed.bin"
    while :; do
        if ! running large-live-stream; then
            complete large-live-stream 1 16384
            fail 'held client exited before warm report'
        fi
        if [ -f "$held_output" ] && [ "$(wc -l <"$held_output")" -ge 4 ]; then
            break
        fi
        [ "$(seconds)" -lt "$((held_started + 20))" ] || fail 'held client warm report deadline'
        sleep .05
    done
    # Snapshot all bytes so an early extra or partial row cannot be
    # dropped by taking just the first four lines.
    head -c 16385 "$held_output" >"$held_prefix"
    [ "$(wc -c <"$held_prefix")" -le 16384 ] && cmp -s "$held_prefix" "$held_output" &&
        running large-live-stream || fail 'held client changed or exited before warm report'
    if live_loss_owner_marker owner4-cut || live_loss_owner_marker owner4-routes-closed; then
        fail 'owner cut preceded the held warm report'
    fi
    [ ! -s "$out/large-live-stream.err" ] || growth_failed_job large-live-stream unexpected-stderr
    live_loss_stream_report large-live-warm "$held_prefix"

    live_loss_held_marker owner4-cut 20
    live_loss_held_marker owner4-routes-closed 12
    # The client enforces 54 seconds total. Allow for the shell clock
    # rounding to whole seconds, without granting another full deadline.
    held_remaining=$((held_started + 55 - $(seconds)))
    [ "$held_remaining" -gt 0 ] || fail 'held client completion deadline'
    complete large-live-stream "$held_remaining" 16384
    [ ! -s "$out/large-live-stream.err" ] || growth_failed_job large-live-stream unexpected-stderr
    head -n 4 "$held_output" | cmp -s - "$held_prefix" || fail 'held client warm prefix changed'
    tail -n +5 "$held_output" >"$out/large-live-held.out"
    live_loss_stream_report large-live-held "$out/large-live-held.out"
}

# Read one snapshot of the relay's bounded log. The warm receipt, if
# present, must belong to this router and precede its only close receipt.
live_loss_relay_sample() {
    awk -v role="$role" -v phase="$1" '
        /^LAB_RELAY_OWNER4([[:space:]]|$)/ {
            count++
            if ($0 == "LAB_RELAY_OWNER4 role=" role " state=open" && count == 1) next
            if ($0 == "LAB_RELAY_OWNER4 role=" role " state=closed" && !closed &&
                count == (warm == "" ? 2 : 3)) { closed = 1; next }
            if ($1 == "LAB_RELAY_OWNER4" && $2 == "role=" role && $3 == "state=warm" &&
                NF == 4 && $4 ~ /^bytes=[1-9][0-9]*$/ && length($4) <= 20 && count == 2 && !closed) {
                warm = substr($4, 7)
                if (warm + 0 < 1048576 || $0 != "LAB_RELAY_OWNER4 role=" role " state=warm bytes=" warm) bad = 1
                next
            }
            bad = 1
        }
        END {
            if (bad || !count || (phase == "initial" && count != 1) ||
                (phase == "waiting" && closed) || (phase == "closed" && !closed)) exit 1
            if (warm != "") print warm
        }
    ' "$out/relay.out"
}

live_loss_relay_start() {
    case "$DUAL_PROFILE:$slot:$role" in
        shared-large-append-v1:11:router-a|shared-large-append-v1:12:router-b) ;;
        *) fail 'invalid live-loss relay role' ;;
    esac
    for marker in owner4-cut owner4-routes-closed; do
        [ ! -e "/host/$marker" ] && [ ! -L "/host/$marker" ] || fail "stale $marker"
    done
    launch relay 65536 /host/relay "$role" --owner4-live
    expect_line relay "^LAB_RELAY_READY role=$role$" 8
    expect_line relay "^LAB_RELAY_OWNER4 role=$role state=open$" 5
    live_loss_relay_sample initial >/dev/null || fail 'invalid initial live-loss relay evidence'
    printf 'DUAL_OWNER4_RELAY slot=%s boot=%s state=open\n' "$slot" "$boot"
}

live_loss_cut_seen() {
    [ -e /host/owner4-cut ] || [ -L /host/owner4-cut ]
}

live_loss_relay_cut() {
    cut_limit=$(($(seconds) + 115))
    warm_reported=0
    until live_loss_cut_seen; do
        running relay || fail 'live-loss relay exited before owner cut'
        if ! warm_bytes=$(live_loss_relay_sample waiting); then
            # The relay can observe the host marker between the shell's
            # marker check and log read.
            live_loss_cut_seen && break
            fail 'invalid live-loss relay evidence before owner cut'
        fi
        if [ "$warm_reported" = 0 ] && [ -n "$warm_bytes" ]; then
            printf 'DUAL_OWNER4_RELAY slot=%s boot=%s state=warm bytes=%s\n' "$slot" "$boot" "$warm_bytes"
            warm_reported=1
        fi
        [ "$(seconds)" -lt "$cut_limit" ] || fail 'live owner cut deadline'
        sleep .05
    done
    bounded_marker owner4-cut 1
    expect_line relay "^LAB_RELAY_OWNER4 role=$role state=closed$" 5
    live_loss_relay_flush
    printf 'DUAL_OWNER4_RELAY slot=%s boot=%s state=closed\n' "$slot" "$boot"
}

live_loss_relay_flush() {
    live_loss_relay_sample closed >/dev/null || fail 'invalid final live-loss relay evidence'
}
