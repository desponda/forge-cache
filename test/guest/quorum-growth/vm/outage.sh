#!/bin/sh
# Source after owner.sh's lifecycle helpers. For an explicitly opted-in
# fresh owner 6 or voter 3, call outage_arm after prepare, before startup.
# Replace ready_and_wait with outage_ready_and_wait RESTART_CALLBACK.
# The callback takes "reopen", validates the existing role data, uses
# start_daemon with strict settings, and waits for normal role readiness
# (including the saved voter identity comparison). Keep phase=fresh and
# the original role receipt. On return, call the ordinary stop_daemon.
#
# The host publishes empty regular handshake markers atomically in the
# order below. Confirmations follow the matching role records. Retain
# all markers through final shutdown. See outage-control.sh for requests.

outage_token() {
    if [ -e "$1" ] || [ -L "$1" ]; then
        [ -f "$1" ] && [ ! -L "$1" ] && [ ! -s "$1" ] || return 1
        stat -c '%d:%i' "$1"
    fi
}

outage_scan() {
    outage_stop=0
    if [ -e "$1/stop" ] || [ -L "$1/stop" ]; then
        [ -f "$1/stop" ] && [ ! -L "$1/stop" ] || fail 'invalid stop marker'
        outage_stop=1
    fi
    # Sample newest to oldest. Appending a marker during the scan cannot
    # create an apparent gap when the host follows the publication order.
    outage_count=0 outage_sample=
    for outage_file in voter-confirmed rejoin-voter owner-confirmed rejoin-owner offline-confirmed offline; do
        outage_id=$(outage_token "$1/$outage_file") || fail "invalid $outage_file marker"
        if [ -n "$outage_id" ]; then
            outage_count=$((outage_count + 1))
            outage_sample=" $outage_id$outage_sample"
        elif [ "$outage_count" -ne 0 ]; then
            fail "missing $outage_file before a later outage marker"
        fi
    done
    case "$outage_sample " in
        "${outage_tokens-} "*) ;;
        *) fail 'outage handshake marker removed or replaced' ;;
    esac
    outage_tokens=$outage_sample
    [ "$outage_stop" = 0 ] || [ "$outage_count" = 6 ] ||
        fail 'stop arrived before both rejoin confirmations'
}

outage_same_boot() {
    IFS= read -r outage_boot </proc/sys/kernel/random/boot_id &&
        boot_id "$outage_boot" && [ "$outage_boot" = "$outage_initial_boot" ] &&
        [ "$boot" = "$outage_initial_boot" ] ||
        fail 'outage guest boot identity changed'
}

outage_clear() {
    [ "$outage_count" = 0 ] ||
        fail 'outage marker arrived before readiness'
}

outage_arm() {
    case "$role:$slot:$phase" in
        owner:6:fresh) outage_rejoin_step=3 ;;
        voter:3:fresh) outage_rejoin_step=5 ;;
        *) fail 'outage requires fresh owner 6 or voter 3' ;;
    esac
    [ -z "${outage_state-}" ] || fail 'outage already armed'
    outage_initial_boot=$boot
    outage_same_boot
    outage_scan "$shared"
    outage_clear
    outage_state=armed
}

outage_budget() {
    outage_now=$(seconds) || fail 'cannot read guest uptime'
    [ "$outage_now" -lt "$deadline" ] || fail 'outage time budget exhausted'
}

outage_halt() {
    outage_pid=$pid outage_born=$born
    live "$pid" "$born" || fail 'daemon exited before requested outage'
    kill -KILL "$pid" || fail 'cannot signal outage daemon'
    exited "$pid" "$born" 2 || fail 'outage daemon did not exit'
    pid= born=
    [ "$status" = 137 ] || fail "unexpected outage daemon exit $status"
    exited "$logger" "$logger_born" 2 || fail 'outage log reader did not drain'
    logger= logger_born=
    [ "$status" = 0 ] || fail 'outage log reader failed'
    [ "$(wc -c <"$scratch/daemon.log")" -le 8192 ] ||
        fail 'outage daemon log exceeded 8 KiB'
    [ -p "$scratch/log.pipe" ] && [ ! -L "$scratch/log.pipe" ] ||
        fail 'missing outage log pipe'
    rm -- "$scratch/log.pipe"
    mv -- "$scratch/daemon.log" "$scratch/before-outage.log"
}

outage_ready_and_wait() {
    [ "$#" = 1 ] && [ "${outage_state-}" = armed ] ||
        fail 'outage requires one armed restart callback'
    budget
    outage_scan "$shared"
    outage_clear
    printf '%s_READY slot=%s phase=%s boot=%s endpoint=%s\n' "$label" "$slot" "$phase" "$boot" "$endpoint"
    outage_state=waiting
    while :; do
        budget
        outage_scan "$shared"
        [ "$outage_count" -le 1 ] || fail 'offline confirmation preceded daemon exit'
        [ "$outage_count" = 0 ] || break
        sleep .2
    done
    outage_halt
    outage_state=offline
    outage_same_boot
    outage_budget
    outage_scan "$shared"
    [ "$outage_count" = 1 ] || fail 'offline confirmation preceded daemon exit'
    printf '%s_OFFLINE slot=%s phase=%s boot=%s endpoint=%s pid=%s birth=%s status=137\n' \
        "$label" "$slot" "$phase" "$boot" "$endpoint" "$outage_pid" "$outage_born"

    while :; do
        outage_budget
        outage_scan "$shared"
        [ "$outage_count" -le "$outage_rejoin_step" ] ||
            fail 'rejoin confirmation preceded daemon restart'
        [ "$outage_count" -lt "$outage_rejoin_step" ] || break
        sleep .2
    done
    outage_state=restarting
    outage_same_boot
    "$1" reopen
    [ "$phase" = fresh ] || fail 'restart changed the guest phase'
    budget
    outage_same_boot
    live "$logger" "$logger_born" || fail 'reopened daemon has no log reader'
    [ "$pid:$born" != "$outage_pid:$outage_born" ] || fail 'outage daemon identity was reused'
    outage_scan "$shared"
    [ "$outage_count" = "$outage_rejoin_step" ] ||
        fail 'rejoin confirmation preceded daemon readiness'
    printf '%s_REJOINED slot=%s phase=%s boot=%s endpoint=%s pid=%s birth=%s\n' \
        "$label" "$slot" "$phase" "$boot" "$endpoint" "$pid" "$born"
    outage_state=rejoined

    while :; do
        budget
        outage_scan "$shared"
        [ "$outage_stop" = 0 ] || return 0
        sleep .2
    done
}
