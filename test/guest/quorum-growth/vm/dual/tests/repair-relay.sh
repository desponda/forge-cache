#!/bin/sh
# Exercise the live-repair relay protocol using only bounded synthetic logs.
set -efu
umask 077
here=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-repair-relay-test.XXXXXX")
trap 'rm -r -- "$tmp"' EXIT HUP INT TERM

fail() { printf 'repair-relay test: %s\n' "$*" >&2; exit 1; }

run_protocol() (
    case_name=$1
    out=$tmp/$case_name
    host=$out/host
    mkdir -p "$host"
    repair_relay_host=$host
    DUAL_PROFILE=shared-large-append-v1 DUAL_PHASE=live-repair
    slot=11 role=router-a boot=01234567-89ab-cdef-0123-456789abcdef
    tick=0 relay_alive=1

    seconds() { printf '%s\n' "$tick"; }
    running() { [ "$1" = relay ] && [ "$relay_alive" = 1 ]; }
    launch() {
        [ "$#" = 5 ] && [ "$1:$2:$3:$4:$5" = 'relay:65536:/host/relay:router-a:--owner4-repair' ] ||
            fail 'wrong repair relay launch'
        printf 'LAB_RELAY_READY role=router-a\nLAB_RELAY_OWNER4 role=router-a state=open\n' >"$out/relay.out"
    }
    expect_line() {
        [ "$1" = relay ] && [ -f "$out/relay.out" ] || fail 'wrong relay evidence file'
        grep -Eq "$2" "$out/relay.out" || fail "missing expected relay line: $2"
    }
    sleep() {
        [ "$1" = .05 ] || fail 'unexpected relay wait interval'
        tick=$((tick + 1))
        case "$case_name:$tick" in
            bad-profile:*|stale-marker:*|missing-warm:*|bad-role:*) ;;
            normal:1|drain:1|exited:1) printf 'LAB_RELAY_OWNER4 role=router-a state=warm bytes=1048576\n' >>"$out/relay.out" ;;
            duplicate-warm:1)
                printf 'LAB_RELAY_OWNER4 role=router-a state=warm bytes=1048576\nLAB_RELAY_OWNER4 role=router-a state=warm bytes=1048576\n' >>"$out/relay.out"
                ;;
            bad-bytes:1) printf 'LAB_RELAY_OWNER4 role=router-a state=warm bytes=01048576\n' >>"$out/relay.out" ;;
            drain:2|exited:2) : >"$host/owner4-cut" ;;
            exited:3) relay_alive=0 ;;
            drain:3) printf 'LAB_RELAY_OWNER4 role=router-a state=closed\n' >>"$out/relay.out" ;;
            normal:2) printf 'LAB_RELAY_OWNER4 role=router-a state=closed\n' >>"$out/relay.out"; : >"$host/owner4-cut" ;;
            bad-order:1) printf 'LAB_RELAY_OWNER4 role=router-a state=warm bytes=1048576\n' >>"$out/relay.out" ;;
            bad-order:2)
                printf 'LAB_RELAY_OWNER4 role=router-a state=closed\nLAB_RELAY_OWNER4 role=router-a state=reopened\n' >>"$out/relay.out"
                : >"$host/owner4-cut"
                ;;
            normal:3|drain:4) : >"$host/owner4-routes-closed" ;;
            normal:4|drain:5) printf 'LAB_RELAY_OWNER4 role=router-a state=reopened\n' >>"$out/relay.out"; : >"$host/owner4-rejoined" ;;
            normal:5|drain:6) : >"$host/owner4-routes-ready" ;;
            missing-reopen:1) printf 'LAB_RELAY_OWNER4 role=router-a state=warm bytes=1048576\n' >>"$out/relay.out" ;;
            missing-reopen:2) printf 'LAB_RELAY_OWNER4 role=router-a state=closed\n' >>"$out/relay.out"; : >"$host/owner4-cut" ;;
            missing-reopen:3) : >"$host/owner4-routes-closed" ;;
            missing-reopen:4) : >"$host/owner4-rejoined" ;;
            missing-reopen:*) ;;
            *) fail "unexpected fixture wait in $case_name at $tick" ;;
        esac
    }

    . "$here/large/repair-relay.sh"
    [ "$case_name" != bad-profile ] || DUAL_PHASE=live-loss
    [ "$case_name" != bad-role ] || role=router-b
    if [ "$case_name" = stale-marker ]; then ln -s missing "$host/owner4-cut"; fi
    repair_relay_start
    repair_relay_cut
    repair_relay_reopen
)

run_protocol normal >"$tmp/normal.out" || fail 'normal repair protocol rejected'
cat >"$tmp/expected" <<'ROWS'
DUAL_OWNER4_RELAY slot=11 boot=01234567-89ab-cdef-0123-456789abcdef state=open
DUAL_OWNER4_RELAY slot=11 boot=01234567-89ab-cdef-0123-456789abcdef state=warm bytes=1048576
DUAL_OWNER4_RELAY slot=11 boot=01234567-89ab-cdef-0123-456789abcdef state=closed
DUAL_OWNER4_RELAY slot=11 boot=01234567-89ab-cdef-0123-456789abcdef state=reopened
ROWS
cmp -s "$tmp/expected" "$tmp/normal.out" || fail 'wrong ordered router witness output'

run_protocol drain >"$tmp/drain.out" || fail 'delayed drain rejected'
cmp -s "$tmp/expected" "$tmp/drain.out" || fail 'delayed drain changed evidence'
for bad in exited bad-profile bad-role stale-marker missing-warm missing-reopen duplicate-warm bad-bytes bad-order; do
    if run_protocol "$bad" >"$tmp/$bad.out" 2>"$tmp/$bad.err"; then
        fail "accepted $bad"
    fi
    [ ! -s "$tmp/$bad.err" ] || ! grep -q 'unexpected fixture wait' "$tmp/$bad.err" ||
        fail "unexpectedly waited in $bad"
done

printf 'live-repair relay shell checks passed\n'
