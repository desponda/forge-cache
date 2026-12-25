#!/bin/sh
# Offline marker and controller checks. Daemons and etcdctl are doubles.
set -efu
umask 077
case "$0" in */*) here=${0%/*} ;; *) here=. ;; esac
. "$here/outage.sh"
root=$(mktemp -d "${TMPDIR:-/tmp}/forge-outage-test.XXXXXX")
trap 'rm -rf -- "$root"' EXIT
case "$(uname -s)" in Darwin) stat() { command stat -f '%d:%i' "$3"; } ;; esac

fail() { printf '%s\n' "$*" >&2; exit 1; }
seconds() { printf '10\n'; }
live() { [ -n "$1" ] && [ -n "$2" ]; }
budget() { live "$pid" "$born" || fail 'test daemon not live'; outage_budget; }
outage_same_boot() { [ "$kernel_boot" = "$outage_initial_boot" ] || fail 'boot changed'; }
outage_halt() {
    [ "$pid:$born" = 11:100 ] || fail 'wrong outage child'
    outage_pid=$pid outage_born=$born
    pid= born= logger= logger_born=
}
restart() {
    [ "$#" = 1 ] && [ "$1" = reopen ] && [ -z "$pid$logger" ] || fail 'expected strict reopen'
    pid=12 born=110 logger=22 logger_born=109
    case "$scenario" in
        boot) kernel_boot=changed ;;
        replaced) : >"$root/replacement"; mv -f "$root/replacement" "$shared/offline" ;;
    esac
}
sleep() {
    case "$outage_state:$scenario" in
        waiting:early) : >"$shared/rejoin-owner" ;;
        waiting:*) : >"$shared/offline" ;;
        offline:stop) : >"$shared/stop" ;;
        offline:*)
            : >"$shared/offline-confirmed"
            : >"$shared/rejoin-owner"
            if [ "$role" = voter ]; then
                : >"$shared/owner-confirmed"
                : >"$shared/rejoin-voter"
            fi
            ;;
        rejoined:*)
            for marker in owner-confirmed rejoin-voter voter-confirmed; do
                [ -f "$shared/$marker" ] || : >"$shared/$marker"
            done
            : >"$shared/stop"
            ;;
        *) fail 'unexpected wait' ;;
    esac
}
trial() (
    scenario=$1
    role=owner label=OWNER slot=6 phase=fresh endpoint=192.0.2.22:19106
    boot=11111111-2222-4333-8444-555555555555 kernel_boot=11111111-2222-4333-8444-555555555555
    pid=11 born=100 logger=21 logger_born=99 deadline=11
    shared=$root/$scenario
    mkdir "$shared"
    case "$scenario" in
        voter) role=voter label=VOTER slot=3 endpoint=http://198.51.100.4:19203 ;;
        expired) deadline=10 ;;
        cold) phase=reopen ;;
        stale) : >"$shared/offline" ;;
    esac
    outage_arm
    outage_ready_and_wait restart
)
trial owner >"$root/role"
grep -Fxq 'OWNER_OFFLINE slot=6 phase=fresh boot=11111111-2222-4333-8444-555555555555 endpoint=192.0.2.22:19106 pid=11 birth=100 status=137' "$root/role"
grep -Fxq 'OWNER_REJOINED slot=6 phase=fresh boot=11111111-2222-4333-8444-555555555555 endpoint=192.0.2.22:19106 pid=12 birth=110' "$root/role"
trial voter >"$root/role"
grep -Fxq 'VOTER_REJOINED slot=3 phase=fresh boot=11111111-2222-4333-8444-555555555555 endpoint=http://198.51.100.4:19203 pid=12 birth=110' "$root/role"
reject() {
    if trial "$1" >"$root/role" 2>"$root/error"; then fail "accepted $1"; fi
    grep -Fxq "$2" "$root/error"
    ! grep -q '_REJOINED' "$root/role"
}
reject early 'missing offline-confirmed before a later outage marker'
reject stop 'stop arrived before both rejoin confirmations'
reject stale 'outage marker arrived before readiness'
reject expired 'outage time budget exhausted'
reject cold 'outage requires fresh owner 6 or voter 3'
reject boot 'boot changed'
reject replaced 'outage handshake marker removed or replaced'

. "$here/outage-control.sh"
out=$root remote=1 repair=1 deadline=20
printf '%s' config >"$out/route-committed.bin"
outage_count=0
outage_scan() { outage_stop=0; }
mark() {
    case "$1" in
        'fault_request stage=offline') outage_count=2 ;;
        'fault_request stage=owner') outage_count=4 ;;
        'fault_request stage=voter') outage_count=6 ;;
    esac
}
launch() {
    case "$4" in
        --endpoints=http://198.51.100.2:19201) member=18446744073709551611 ;;
        --endpoints=http://198.51.100.3:19202) member=18446744073709551612 ;;
        --endpoints=http://198.51.100.4:19203) member=18446744073709551613 ;;
        *) fail 'wrong voter endpoint' ;;
    esac
    case "$1:$member" in *-disconnected-*:18446744073709551613) fail 'queried stopped voter' ;; esac
    value=Y29uZmln
    if [ "${changed-}" = config ]; then value=YmFk; fi
    printf '{"header":{"cluster_id":18446744073709551615,"member_id":%s},"kvs":[{"key":"L2ZvcmdlL3YxL2NvbmZpZw==","value":"%s"}],"count":1}\n' \
        "$member" "$value" >"$out/$1.out"
}
collect() { collected=0; }
disconnect_pair
restore_owner
if ( changed=config; restore_voter ) 2>"$out/error"; then fail 'accepted changed CONFIG'; fi
grep -Fq 'wrong CONFIG or voter identity' "$out/error"
restore_voter
[ "$outage_control_state:$outage_count" = voter:6 ]
printf 'outage guest tests passed\n'
