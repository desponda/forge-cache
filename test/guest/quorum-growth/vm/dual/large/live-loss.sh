#!/bin/sh
# Sourced only for the independent live owner-4 loss phase.
live_loss_controller() {
    large_probe large-cold "$out/large-committed.bin" 22
    bounded_marker owner4-cut 20
    bounded_marker owner4-routes-closed 12
    large_probe large-disk-loss "$out/large-committed.bin" 19
    snapshot_config large-live-loss-cut
    cmp -s "$out/large-committed.bin" "$out/large-live-loss-cut.bin" &&
        cmp -s "$out/large-committed.revision" "$out/large-live-loss-cut.revision" ||
        fail 'live loss changed the retained CONFIG or revision'
    status_check large-live-loss-status active 2 4 "$rev"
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
