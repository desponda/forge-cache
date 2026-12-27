#!/bin/sh
# Exercise the real launcher's capture policy without starting any guests.
set -efu
here=$(cd "$(dirname "$0")/.." && pwd -P)
growth_helpers_only=1 growth_live_relay=1
. "$here/../../run.sh"
live_log router-pool
live_log relay
if live_log owner; then exit 1; fi

# A file-size limit on the supervisor is inherited by spool-writing workers.
# Their logs need the bounded FIFO capture used by other disk writers.
growth_pool_spool=1
if live_log router-pool; then
    echo 'disk-backed pool would inherit the log file limit' >&2
    exit 1
fi
live_log relay
# The held probe must expose four progress lines before it can finish.
live_log large-live-stream
# The repair client also waits for host decisions after each flushed gate.
live_log large-live-repair
if live_log large-cold || live_log large-disk-loss || live_log grow; then exit 1; fi
# Exercise the real file limit with a transcript larger than 8 KiB.
# BusyBox ash uses 512-byte units. The repair client may write 16 KiB.
(
    out=$(mktemp -d "${TMPDIR:-/tmp}/dual-capture.XXXXXXXX")
    trap 'rm -f "$out/large-live-repair.out" "$out/large-live-repair.err"; rmdir "$out"' EXIT
    jobs=$out TMPDIR=$out repair=0
    register() { client=$2; }
    launch large-live-repair 16384 head -c 16384 /dev/zero
    wait "$client"
    [ "$(wc -c <"$out/large-live-repair.out")" -eq 16384 ]
    [ ! -s "$out/large-live-repair.err" ]
)
growth_live_relay=0
if live_log large-live-stream || live_log large-live-repair || live_log relay; then exit 1; fi
echo 'disk-backed pool uses bounded pipe capture'
