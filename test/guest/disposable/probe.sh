#!/bin/sh
# Run only on disposable guest 1, after the host publishes the phase barrier.
set -efu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin TMPDIR=/run

fail() {
    printf 'disposable probe: %s\n' "$*" >&2
    if [ -n "${work:-}" ]; then
        for stream in out err; do
            if [ -s "$work/$stream" ]; then
                head -c 1024 "$work/$stream" | sed "s/^/probe $stream /" >&2
                printf '\n' >&2
            fi
        done
    fi
    exit 1
}

[ "$#" -eq 1 ] || fail 'expected one disposable probe step'
step=$1
fleet=
case $step in
    fresh) phase=fresh ;;
    reopen|down) phase=reopen ;;
    fleet-seed|fleet-mixed|fleet-active) phase=fresh; fleet=1 ;;
    fleet-reopen) phase=reopen; fleet=1 ;;
    roll-seed) phase=fresh; fleet=2 ;;
    roll-reopen|roll-down|roll-refill) phase=reopen; fleet=2 ;;
    roll-steady) phase=steady; fleet=2 ;;
    *) fail 'unknown disposable probe step' ;;
esac

read -r cmdline </proc/cmdline
guest_slot= guest_phase= guest_fleet=
for word in $cmdline; do
    case $word in
        forgeid=*)
            [ -z "$guest_slot" ] || fail 'duplicate guest slot'
            guest_slot=${word#forgeid=}
            [ "$guest_slot" = 1 ] || fail 'only guest 1 runs probes'
            ;;
        forgephase=*)
            [ -z "$guest_phase" ] || fail 'duplicate guest phase'
            guest_phase=${word#forgephase=}
            [ "$guest_phase" = "$phase" ] || fail 'boot phase mismatch'
            ;;
        forgefleet=*)
            [ -z "$guest_fleet" ] || fail 'duplicate fleet mode'
            guest_fleet=${word#forgefleet=}
            { [ "$guest_fleet" = 1 ] || [ "$guest_fleet" = 2 ]; } || fail 'invalid fleet mode'
            ;;
    esac
done
[ "$guest_slot" = 1 ] && [ "$guest_phase" = "$phase" ] || fail 'missing slot or phase'
[ "$guest_fleet" = "$fleet" ] || fail 'probe step does not match fleet mode'
IFS= read -r boot </proc/sys/kernel/random/boot_id
printf '%s\n' "$boot" |
    grep -Eq '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' || fail 'invalid boot ID'

[ -f /host/members ] && [ ! -L /host/members ] &&
    [ "$(wc -c </host/members)" -eq 284 ] || fail 'invalid members file'
{
    IFS= read -r cas || fail 'missing CAS line'
    IFS= read -r actions || fail 'missing action line'
    if IFS= read -r extra || [ -n "$extra" ]; then fail 'extra members data'; fi
} </host/members
printf '%s\n' "$cas" | grep -Eq '^19101=[0-9a-f]{64},19102=[0-9a-f]{64}$' ||
    fail 'invalid CAS roster'
printf '%s\n' "$actions" | grep -Eq '^19201=[0-9a-f]{64},19202=[0-9a-f]{64}$' ||
    fail 'invalid action roster'
cas0=${cas#19101=} cas1=${cas##*=} ac0=${actions#19201=} ac1=${actions##*=}
cas0=${cas0%%,*} ac0=${ac0%%,*}
seen=
for pin in "$cas0" "$cas1" "$ac0" "$ac1"; do
    case " $seen " in *" $pin "*) fail 'duplicate member pin' ;; esac
    seen="$seen $pin"
done

if [ -n "$fleet" ]; then
    [ -f /host/candidate ] && [ ! -L /host/candidate ] &&
        [ "$(wc -c </host/candidate)" -eq 71 ] || fail 'invalid candidate file'
    {
        IFS= read -r candidate || fail 'missing candidate line'
        if IFS= read -r extra || [ -n "$extra" ]; then fail 'extra candidate data'; fi
    } </host/candidate
    printf '%s\n' "$candidate" | grep -Eq '^19103=[0-9a-f]{64}$' ||
        fail 'invalid candidate member'
    cas2=${candidate#19103=}
    printf '%s\n' "$cas2" | grep -Eq '[1-9a-f]' || fail 'zero candidate pin'
    case " $seen " in
        *" $cas2 "*) fail 'duplicate candidate pin' ;;
    esac
fi

work=$(mktemp -d /run/disposable-probe.XXXXXX)
trap 'rm -rf "$work"' EXIT
trap 'exit 1' HUP INT TERM

# This report is a flat, compact JSON object. Compare its exact field set and
# values without depending on the order in which the probe serializes them.
check_report() {
    awk -v mode="$verb" -v port="$port" -v id="$id" -v bytes="$bytes" -v pin="$owner_pin" '
        BEGIN {
            want["schema"] = "\"forge-quorum-probe-v1\""
            want["mode"] = "\"" mode "\""
            want["port"] = port
            want["first"] = id
            want["count"] = 1
            miss = (mode == "action-miss")
            absent = (mode == "owner-absent")
            want["verified_records"] = (miss || absent) ? 0 : 1
            want["verified_bytes"] = (miss || absent) ? 0 : bytes
            if (mode == "owner-audit" || absent) {
                want["owner_identity"] = "\"" pin "\""
                want["verified_blobs"] = absent ? 0 : 3
                want["missing_actions"] = 1
                if (absent) want["missing_blobs"] = 3
            } else {
                want["missing_records"] = miss ? 1 : 0
                want["refused_first"] = "null"
                want["refused_blob_writes"] = 0
                want["refused_action_updates"] = 0
                want["refused_action_reads"] = 0
                want["retryable_presence_probes"] = 0
            }
        }
        NR == 1 && /^\{.*\}$/ {
            count = split(substr($0, 2, length($0) - 2), fields, ",")
            for (i = 1; i <= count; i++) {
                if (split(fields[i], kv, ":") != 2 || kv[1] !~ /^"[a-z_]+"$/) exit 1
                key = substr(kv[1], 2, length(kv[1]) - 2)
                if (!(key in want) || ("x" kv[2]) != ("x" want[key])) exit 1
                delete want[key]
            }
            valid = 1
            for (key in want) valid = 0
        }
        END { if (NR != 1 || !valid) exit 1 }
    ' "$work/out"
}

point() {
    kind=$1 port=$2 owner_pin=$3
    verb=$kind rc=0
    if [ "$kind" = miss ]; then verb=action-miss; fi
    (ulimit -f 16; exec timeout -k 2 30 env -i LC_ALL=C PATH="$PATH" TMPDIR=/run \
        /host/quorum-probe "$verb" "$port" "$id" 1) >"$work/out" 2>"$work/err" || rc=$?
    [ "$rc" -eq 0 ] && [ ! -s "$work/err" ] &&
        check_report || fail "$verb failed on port $port for record $id (exit $rc)"
    observed_bytes=$bytes
    case "$kind" in miss|owner-absent) observed_bytes=0 ;; esac
    printf 'DLAB_PROBE slot=1 boot=%s phase=%s step=%s mode=%s port=%s id=%s ac_slot=%s cas_slot=%s bytes=%s pin=%s\n' \
        "$boot" "$phase" "$step" "$kind" "$port" "$id" "$action_slot" "$cas_slot" "$observed_bytes" "$owner_pin"
}

# quorum-probe-v1 fixtures from the process trial. Each record has three
# dependencies on the indicated CAS owner, independent of its action slot.
if [ "$step" != fleet-mixed ]; then
    for id in 1 2 8 12; do
        case $id in
            1)  action_slot=0 cas_slot=0 bytes=143641 seed_edge=19000 ;;
            2)  action_slot=1 cas_slot=1 bytes=156056 seed_edge=19001 ;;
            8)  action_slot=1 cas_slot=0 bytes=172554 seed_edge=19000 ;;
            12) action_slot=0 cas_slot=1 bytes=184722 seed_edge=19001 ;;
        esac
        case "$step" in
            fresh|fleet-seed|roll-seed) point seed "$seed_edge" - ;;
            roll-refill) if [ "$cas_slot" = 0 ]; then point seed 19000 -; fi ;;
        esac
        expected=verify
        if { [ "$step" = down ] && [ "$action_slot" = 0 ]; } ||
            { [ "$step" = roll-down ] && [ "$cas_slot" = 0 ]; }; then expected=miss; fi
        point "$expected" 19000 -
        point "$expected" 19001 -
        case "$step:$cas_slot" in
            roll-down:0) ;;
            roll-refill:0) point owner-audit 19103 "$cas2" ;;
            roll-steady:0)
                point owner-audit 19103 "$cas2"
                point owner-absent 19102 "$cas1"
                ;;
            roll-steady:1)
                point owner-audit 19102 "$cas1"
                point owner-absent 19103 "$cas2"
                ;;
            *:0) point owner-audit 19101 "$cas0" ;;
            *) point owner-audit 19102 "$cas1" ;;
        esac
    done
fi

case $step in
    fleet-mixed|fleet-active|fleet-reopen)
        # ID 25's CAS buckets 17112, 25494 and 12252 all move from
        # index 0 to index 2. Its action remains on shard 0.
        id=25 action_slot=0 cas_slot=2 bytes=192641
        if [ "$step" = fleet-mixed ]; then point seed 19000 -; fi
        point verify 19000 -
        point verify 19001 -
        point owner-audit 19103 "$cas2"
        ;;
esac
