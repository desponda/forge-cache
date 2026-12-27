#!/bin/sh
# Synthetic seven-guest transcripts. Never use these rows as rehearsal evidence.
set -eu
umask 077
export LC_ALL=C

here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
[ "$#" -le 1 ] || { echo 'usage: tests/fleet-verify.sh [VERIFIER]' >&2; exit 2; }
verify=${1-"$here/../fleet-verify.sh"}
[ -f "$verify" ] || { echo "missing fleet transcript verifier: $verify" >&2; exit 2; }
work=$(mktemp -d "${TMPDIR:-/tmp}/forge-fleet-verify.XXXXXXXX")
trap 'rm -rf -- "$work"' 0
trap 'exit 1' HUP INT TERM

hex() { printf '%064d' "$1"; }
# Slot order is the reverse of canonical roster order. These decimal-looking
# IDs differ below the precision of an awk number.
root_id() { printf '8%063d' "$((3 - $1))"; }
hash() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum; else shasum -a 256; fi | cut -d ' ' -f 1
}
uuid() { printf 'ca5e0000-0000-4000-800%d-%012d' "$1" "$2"; }

cas="19101=$(hex 3),19102=$(hex 4)"
actions="19201=$(hex 5),19202=$(hex 6)"
candidate="19103=$(hex 7)"
map_body() { printf 'forge-disposable-layout-v1\ncas %s\nactions %s\n' "$cas" "$actions"; }
base=$( { map_body; printf 'sha256 %s\n' "$(map_body | hash)"; } | hash)
stage_body() { printf 'forge-disposable-live-stage-v1\nbase %s\nadd %s\n' "$base" "$candidate"; }
inner_stage() { stage_body; printf 'sha256 %s\n' "$(stage_body | hash)"; }
roster_body() {
    printf 'forge-disposable-live-fleet-v1\nbase %s\nroots %s,%s\n' "$base" "$(root_id 2)" "$(root_id 1)"
}
fleet=$( { roster_body; printf 'sha256 %s\n' "$(roster_body | hash)"; } | hash)
fleet_stage() {
    { printf 'forge-disposable-fleet-stage-v1\nfleet %s\n' "$1"; inner_stage; } | hash
}
stage=$(fleet_stage "$fleet")

receipt() {
    printf '{"base_sha256":"%s","fleet_sha256":"%s","moved_buckets":21845,"original_owners":2,"phase":"%s","root_id":"%s","stage_sha256":"%s","target_owners":3,"total_buckets":65536}\n' \
        "$base" "$fleet" "$1" "$(root_id "$2")" "$stage"
}

host() (
    ms=0
    event() { printf '%s ms=%s\n' "$*" "$ms"; ms=$((ms + 50)); }
    event "HOST_PHASE phase=$phase"
    for slot in 1 2 3 4 5 6 7; do event "HOST_DISK slot=$slot id=16777234:$((200 + slot))"; done
    for marker in candidate members roots go; do event "HOST_MARK name=$marker"; done
    if [ "$phase" = fresh ]; then
        for marker in prepared-1 prepare-2 prepared-2 active-1 mixed; do event "HOST_MARK name=$marker"; done
    else
        event 'HOST_MARK name=active-1'
    fi
    for marker in active-2 all-active finish; do event "HOST_MARK name=$marker"; done
    event 'HOST_LAN sent=4096 drops=0 retries=2'
    event "HOST_COMPLETE phase=$phase"
)

probe() {
    serial "DLAB_PROBE $tag step=$step mode=$1 port=$2 id=$record ac_slot=$ac cas_slot=$cas_slot bytes=$bytes pin=$3"
}

probes() (
    step=$1
    case $step in
        fleet-seed) ids='1 2 8 12' ;;
        fleet-mixed) ids=25 ;;
        fleet-active|fleet-reopen) ids='1 2 8 12 25' ;;
        *) exit 1 ;;
    esac
    for record in $ids; do
        case $record in
            1)  ac=0 cas_slot=0 bytes=143641 ;;
            2)  ac=1 cas_slot=1 bytes=156056 ;;
            8)  ac=1 cas_slot=0 bytes=172554 ;;
            12) ac=0 cas_slot=1 bytes=184722 ;;
            # Action bucket 36744 still selects AC 0. The blobs use
            # buckets 17112, 25494 and 12252, all moved to CAS 2.
            25) ac=0 cas_slot=2 bytes=192641 ;;
        esac
        case $step in
            fleet-seed) probe seed "$((19000 + cas_slot))" - ;;
            fleet-mixed) probe seed 19000 - ;;
        esac
        probe verify 19000 -
        probe verify 19001 -
        if [ "$cas_slot" -eq 2 ]; then member=$(hex 7); else member=$(hex "$((cas_slot + 3))"); fi
        probe owner-audit "$((19101 + cas_slot))" "$member"
    done
)

node() (
    slot=$1
    epoch=1
    if [ "$phase" = reopen ]; then epoch=2; fi
    tag="slot=$slot boot=$(uuid "$epoch" "$slot") phase=$phase"
    serial() { printf '%s\r\n' "$1"; }
    emit() { serial "DLAB_$1 $tag${2:+ $2}"; }
    emit BOOT
    if [ "$slot" -le 2 ]; then
        emit ROOT "id=$(root_id "$slot")"
        emit BOUND "fleet=$fleet"
    else
        emit PIN "pin=$(hex "$slot")"
    fi
    emit READY "layout=$base"
    if [ "$slot" -le 2 ]; then
        if [ "$phase" = fresh ]; then
            if [ "$slot" -eq 1 ]; then
                probes fleet-seed
                emit SEEDED
            fi
            emit PREPARED "json=$(receipt prepared "$slot")"
            if [ "$slot" -eq 1 ]; then emit REFUSED; fi
        fi
        emit ACTIVE "json=$(receipt active "$slot")"
        if [ "$phase:$slot" = fresh:1 ]; then
            probes fleet-mixed
            emit MIXED
        fi
        emit VERIFIED
        if [ "$slot" -eq 1 ]; then
            if [ "$phase" = fresh ]; then probes fleet-active; else probes fleet-reopen; fi
            emit CHECKED
        fi
    fi
    emit DONE
    serial 'FORGE_VM_EXIT=0'
)

fixture() (
    lab=$1
    for phase in fresh reopen; do
        run=$lab/$phase
        mkdir -p "$run/bin"
        printf '%s\n%s\n' "$cas" "$actions" >"$run/bin/members"
        printf '%s\n' "$candidate" >"$run/bin/candidate"
        printf '%s,%s\n' "$(root_id 1)" "$(root_id 2)" >"$run/bin/roots"
        for marker in go all-active finish; do : >"$run/bin/$marker"; done
        if [ "$phase" = fresh ]; then
            for marker in prepare-2 mixed; do : >"$run/bin/$marker"; done
            for slot in 1 2; do receipt prepared "$slot" >"$run/bin/prepared-$slot"; done
        fi
        for slot in 1 2; do receipt active "$slot" >"$run/bin/active-$slot"; done
        host >"$run/host.log"
        for slot in 1 2 3 4 5 6 7; do node "$slot" >"$run/node$slot.log"; done
    done
)

rewrite() {
    awk "$2" "$1" >"$work/rewritten"
    mv -- "$work/rewritten" "$1"
}

fixture "$work/clean"
if ! sh "$verify" "$work/clean" >"$work/output" 2>&1; then
    echo 'fleet verifier refused the complete two-boot CRLF fixture' >&2
    cat "$work/output" >&2
    exit 1
fi

for fault in missing-prepare duplicate-prepare duplicate-receipt replay-active wrong-edge-slot wrong-ac-slot wrong-cas-slot \
    missing-candidate-audit partial-active-marker early-mixed-marker early-mixed-probe missing-all-active \
    forged-fleet inner-stage; do
    lab=$work/$fault
    cp -R -- "$work/clean" "$lab"
    diagnostic=
    case $fault in
        missing-prepare)
            rewrite "$lab/fresh/node2.log" '/^DLAB_PREPARED / { next } { print }'
            ;;
        duplicate-prepare)
            rewrite "$lab/fresh/node2.log" '/^DLAB_PREPARED / { print } { print }'
            ;;
        duplicate-receipt)
            cp -- "$lab/fresh/bin/prepared-1" "$lab/fresh/bin/prepared-2"
            ;;
        replay-active)
            fresh_boot=$(uuid 1 2)
            rewrite "$lab/reopen/node2.log" '/^DLAB_ACTIVE / { sub(/boot=[^ ]+/, "boot='"$fresh_boot"'") } { print }'
            ;;
        wrong-edge-slot)
            rewrite "$lab/reopen/node2.log" '/^DLAB_ACTIVE / { sub(/ slot=2 /, " slot=1 ") } { print }'
            ;;
        wrong-ac-slot)
            rewrite "$lab/fresh/node1.log" '/ step=fleet-mixed / && / port=19001 / { sub(/ ac_slot=0 /, " ac_slot=1 ") } { print }'
            ;;
        wrong-cas-slot)
            rewrite "$lab/reopen/node1.log" '/ id=25 / && / port=19103 / { sub(/ cas_slot=2 /, " cas_slot=1 ") } { print }'
            ;;
        missing-candidate-audit)
            rewrite "$lab/reopen/node1.log" '/ id=25 / && / port=19103 / { next } { print }'
            ;;
        partial-active-marker)
            printf '%s' "$(cat "$lab/reopen/bin/active-2")" >"$lab/reopen/bin/active-2"
            ;;
        early-mixed-marker)
            # Swap the marker names while retaining increasing host times.
            rewrite "$lab/fresh/host.log" '/^HOST_MARK name=active-1 / { sub(/name=active-1 /, "name=mixed "); print; next }
                /^HOST_MARK name=mixed / { sub(/name=mixed /, "name=active-1 ") } { print }'
            ;;
        early-mixed-probe)
            rewrite "$lab/fresh/node1.log" '/^DLAB_ACTIVE / { active=$0; next }
                /^DLAB_MIXED / { print active } { print }'
            ;;
        missing-all-active)
            rm -- "$lab/fresh/bin/all-active"
            ;;
        forged-fleet)
            # Both roots agree on the false digest and every receipt carries
            # a stage ID correctly calculated for that false digest.
            (fleet=$(hex 84); stage=$(fleet_stage "$fleet"); fixture "$lab")
            diagnostic='fleet binding differs from enrolled roots'
            ;;
        inner-stage)
            (stage=$(inner_stage | hash); fixture "$lab")
            diagnostic='unexpected receipt field "stage_sha256"'
            ;;
    esac
    rc=0
    sh "$verify" "$lab" >"$work/output" 2>&1 || rc=$?
    if [ "$rc" -ne 1 ] || { [ -n "$diagnostic" ] && ! grep -Fq "$diagnostic" "$work/output"; }; then
        echo "unexpected fleet verifier result for $fault (exit $rc)" >&2
        cat "$work/output" >&2
        exit 1
    fi
done
echo 'disposable fleet transcript controls passed'
