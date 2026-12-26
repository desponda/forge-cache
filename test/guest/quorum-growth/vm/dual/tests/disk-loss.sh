#!/bin/sh
# Exercise the controller's command and handoff contract with synthetic reports.
set -efu
umask 077
here=$(cd "$(dirname "$0")/.." && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-disk-controller.XXXXXX")
trap 'rm -r -- "$tmp"' EXIT
. "$here/large/disk-loss.sh"

fail() { printf '%s\n' "$*" >&2; exit 1; }
growth_failed_job() { fail "$1 $2"; }
old_pin=$(printf '%064d' 1)
new_pin=$(printf '%064d' 2)
first_row() {
    printf '{"verb":"%s","op":"%s","via":"owner4","port":19104,"old_pin":"%s","pin":"%s","code":0}\n' \
        "$1" "$2" "$old_pin" "$3"
}
launch() {
    [ "$#" = 6 ] && [ "$2" = 16384 ] && [ "$3" = /host/client ] &&
        [ "$4" = "$1" ] && [ "$5" = "$config" ] || fail 'wrong client command'
    probe_log=$out/$1.out
    case "$1" in
        large-disk-loss) count=19 route=large-committed ;;
        large-disk-candidate) count=5 route=large-committed ;;
        large-disk-recovered) count=23 route=large-recovered ;;
        *) fail 'unexpected client verb' ;;
    esac
    [ "$6" = "$out/$route.bin" ] || fail 'wrong CONFIG input'
    : >"$probe_log"
    : >"$out/$1.err"
    case "$1" in
        large-disk-candidate)
            pin=$new_pin
            if [ "$case_name" = reused ]; then pin=$old_pin; fi
            first_row "$1" candidate "$pin" >"$probe_log"
            ;;
        large-disk-recovered)
            pin=$new_pin
            if [ "$case_name" = swapped ]; then pin=$(printf '%064d' 3); fi
            first_row "$1" replacement "$pin" >"$probe_log"
            ;;
    esac
    i=$(wc -l <"$probe_log")
    while [ "$i" -lt "$count" ]; do
        printf '{}\n'
        i=$((i+1))
    done >>"$probe_log"
}
complete() {
    [ "$#" = 3 ] && [ "$2" = 33 ] && [ "$3" = 16384 ] || fail 'wrong probe deadline or cap'
    [ "$case_name:$1" != refused:large-disk-candidate ] || fail 'candidate refused'
}
report() { printf 'report %s\n' "$1"; }
bounded_marker() {
    [ "$case_name:$1" != no-routes:owner4-routes-ready ] || fail 'missing host relay barrier'
    printf 'marker %s\n' "$1"
}
disk_loss_pins() { old=$old_pin new=$new_pin; }
snapshot_config() {
    case "$1" in
        large-disk-loss-cut|large-disk-candidate-cut)
            cp "$out/large-committed.bin" "$out/$1.bin"
            printf '10\n' >"$out/$1.revision"
            if [ "$case_name:$1" = changed:large-disk-candidate-cut ]; then printf '11\n' >"$out/$1.revision"; fi
            ;;
        large-recovered)
            printf 'v2\n' >"$out/$1.bin"
            printf '12\n' >"$out/$1.revision"
            ;;
        *) fail 'unexpected CONFIG cut' ;;
    esac
}
status_check() {
    [ "$*" = 'recovered-status active 3 4 12' ] || fail 'wrong status gate'
}
trial() (
    case_name=$1 rev=10 config=$tmp/catalog.conf out=$tmp/$1
    mkdir "$out"
    printf 'v1\n' >"$out/large-committed.bin"
    printf '10\n' >"$out/large-committed.revision"
    printf '\n"%s","another pin"\n' "$old_pin" >"$out/large-committed.pins"
    disk_loss_controller
)

trial success >"$tmp/success.log"
cat >"$tmp/expected" <<'ROWS'
report large-disk-loss
DUAL_DISK_ABSENT owner=4 port=19104 revision=10
marker candidate-ready
marker owner4-routes-ready
report large-disk-candidate
marker replace-done
DUAL_RECOVERED_CONFIG revision=12 data=djIK
report large-disk-recovered
ROWS
cmp "$tmp/expected" "$tmp/success.log"

for case_name in no-routes refused changed reused swapped; do
    if trial "$case_name" >"$tmp/$case_name.log" 2>"$tmp/$case_name.err"; then
        fail "accepted $case_name candidate or recovery"
    fi
    ! grep -q 'report large-disk-recovered' "$tmp/$case_name.log" || fail 'published a failed recovery'
    if [ "$case_name" != swapped ]; then
        ! grep -q 'report large-disk-candidate' "$tmp/$case_name.log" || fail 'released a failed candidate'
    fi
done
relay_open() (
    case_name=$1 slot=12 role=router-b boot=fixture out=$tmp/relay-$1
    mkdir "$out"
    closed='LAB_RELAY_OWNER4 role=router-b state=closed'
    opened='LAB_RELAY_OWNER4 role=router-b state=open'
    printf 'LAB_RELAY_READY role=router-b\n%s\n' "$closed" >"$out/relay.out"
    disk_loss_relay_receipts closed

    bounded_marker() {
        [ "$*" = 'candidate-ready 110' ] || fail 'wrong candidate readiness marker'
        case "$case_name" in
            correct) printf '%s\n' "$opened" >>"$out/relay.out" ;;
            missing) ;;
            wrong-role) printf '%s\n' 'LAB_RELAY_OWNER4 role=router-a state=open' >>"$out/relay.out" ;;
            early) printf '%s\n%s\n' "$opened" "$closed" >"$out/relay.out" ;;
            repeated) printf '%s\n%s\n' "$opened" "$opened" >>"$out/relay.out" ;;
            *) fail 'unexpected relay fixture' ;;
        esac
    }
    expect_line() {
        [ "$1" = relay ] && [ "$3" = 5 ] || fail 'unexpected relay wait'
        grep -Eq "$2" "$out/relay.out" || fail 'missing exact relay acknowledgement'
    }
    disk_loss_relay_open
)

relay_open correct >"$tmp/relay-proof"
grep -Fxq 'DUAL_OWNER4_RELAY slot=12 boot=fixture state=open' "$tmp/relay-proof"
for bad_relay in missing wrong-role early repeated; do
    if relay_open "$bad_relay" >"$tmp/$bad_relay.log" 2>"$tmp/$bad_relay.err"; then
        fail "accepted $bad_relay relay acknowledgement"
    fi
    [ ! -s "$tmp/$bad_relay.log" ] || fail 'published invalid relay readiness'
done
printf 'disk-loss shell handoff fixtures passed\n'
