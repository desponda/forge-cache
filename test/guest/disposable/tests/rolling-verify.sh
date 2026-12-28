#!/bin/sh
# Synthetic verifier controls. These transcripts are not guest trial evidence.
set -eu
umask 077
export LC_ALL=C

here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
[ "$#" -le 1 ] || { echo 'usage: tests/rolling-verify.sh [VERIFIER]' >&2; exit 2; }
verify=${1-"$here/../rolling-verify.sh"}
[ -f "$verify" ] || { echo "missing rolling transcript verifier: $verify" >&2; exit 2; }
work=$(mktemp -d "${TMPDIR:-/tmp}/forge-rolling-verify.XXXXXXXX")
trap 'rc=$?; if [ "$rc" -eq 0 ]; then rm -rf -- "$work"; else echo "fixtures retained at $work" >&2; fi' 0
trap 'exit 1' HUP INT TERM

hex() { printf '%064d' "$1"; }
hash() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum; else shasum -a 256; fi | cut -d ' ' -f 1
}
seal() { printf '%s\nsha256 %s\n' "$1" "$(printf '%s\n' "$1" | hash)"; }
hex_bytes() {
    # printf %b decodes the escaped bytes, including zero bytes.
    printf '%b' "$(printf '%s\n' "$1" | awk '
        { for (i=1; i<length($0); i+=2) {
            hi=index("0123456789abcdef",substr($0,i,1))-1
            lo=index("0123456789abcdef",substr($0,i+1,1))-1
            printf "\\0%03o", 16*hi+lo
        } }
    ')"
}

cas0="19101=$(hex 3)" cas1="19102=$(hex 4)"
actions="19201=$(hex 5),19202=$(hex 6)"
candidate="19103=$(hex 7)"
base=$(seal "$(printf 'forge-disposable-layout-v1\ncas %s,%s\nactions %s\n' "$cas0" "$cas1" "$actions")" | hash)
domain=$({ printf 'forge-disposable-rolling-root-v1\n'; hex_bytes "$base"; } | hash)
zero=$(hex 0)
# Adjacent IDs above exact awk numeric precision. Keep host files in guest
# slot order, while the fleet digest uses ascending ID order.
lo="8$(printf '%063d' 1)" hi="8$(printf '%063d' 2)"

identities() {
    leader=$1
    if [ "$leader" -eq 1 ]; then root1=$lo root2=$hi; else root1=$hi root2=$lo; fi
    fleet=$(seal "$(printf 'forge-disposable-live-fleet-v1\nbase %s\nroots %s,%s\n' "$domain" "$lo" "$hi")" | hash)
    original=$(head_for 0 "$zero" initial "$cas0,$cas1")
    replacement=$(head_for 1 "$original" "replace 0 $cas0" "$candidate,$cas1")
}
head_for() {
    printf 'forge-disposable-roster-v1\n%s %s %s %s\n%s\n%s\n' \
        "$base" "$fleet" "$1" "$2" "$3" "$4" | hash
}

report() (
    kind=$1
    if [ "$2" -eq 1 ]; then root=$root1; else root=$root2; fi
    case $kind in
        original) generation=0 phase_name=active head=$original parent=$zero
            members=$cas0 change=initial replaced=null ;;
        prepared|active) generation=1 phase_name=$kind head=$replacement parent=$original
            members=$candidate change=replace replaced=0 ;;
        *) exit 1 ;;
    esac
    printf '%s%s%s\n' \
        "{\"base_sha256\":\"$base\",\"cas\":[\"$members\",\"$cas1\"],\"change\":\"$change\"," \
        "\"fleet_sha256\":\"$fleet\",\"generation\":$generation,\"head_sha256\":\"$head\",\"parent_sha256\":\"$parent\"," \
        "\"phase\":\"$phase_name\",\"proposal_root\":\"$lo\",\"replaced_slot\":$replaced,\"root_id\":\"$root\"}"
)

host() (
    ms=0
    event() { printf '%s ms=%s\n' "$*" "$ms"; ms=$((ms + 50)); }
    event "HOST_PHASE phase=$phase"
    for slot in 1 2 3 4 5 6 7; do
        [ "$phase:$slot" != steady:3 ] || continue
        event "HOST_DISK slot=$slot id=16777234:$((200 + slot))"
    done
    for marker in candidate members roots go; do event "HOST_MARK name=$marker"; done
    if [ "$phase" != steady ]; then
        for marker in original-1 original-2; do event "HOST_MARK name=$marker"; done
    fi
    if [ "$phase" = reopen ]; then
        event 'HOST_CUT_REQUEST slot=3'
        event 'HOST_CUT_CONFIRMED slot=3'
        # Activation can finish in either order, independently of preparation.
        for marker in cas0-cut routes-closed substitute "prepared-$leader" "prepared-$((3 - leader))" \
            "active-$((3 - leader))" "active-$leader" all-active; do event "HOST_MARK name=$marker"; done
    fi
    if [ "$phase" = steady ]; then
        for marker in "active-$((3 - leader))" "active-$leader" all-active; do event "HOST_MARK name=$marker"; done
    fi
    event 'HOST_MARK name=finish'
    event 'HOST_LAN sent=4096 drops=0 retries=2'
    event "HOST_COMPLETE phase=$phase"
)

probes() (
    step=$1
    row() {
        serial "DLAB_PROBE $tag step=$step mode=$1 port=$2 id=$id ac_slot=$ac cas_slot=$cas bytes=$3 pin=$4"
    }
    for id in 1 2 8 12; do
        case $id in
            1)  ac=0 cas=0 size=143641 ;;
            2)  ac=1 cas=1 size=156056 ;;
            8)  ac=1 cas=0 size=172554 ;;
            12) ac=0 cas=1 size=184722 ;;
        esac
        case $step:$cas in
            roll-seed:*) row seed "$((19000 + cas))" "$size" - ;;
            roll-refill:0) row seed 19000 "$size" - ;;
            roll-down:0) row miss 19000 0 -; row miss 19001 0 -; continue ;;
        esac
        row verify 19000 "$size" -
        row verify 19001 "$size" -
        if [ "$step:$cas" = roll-refill:0 ] || [ "$step:$cas" = roll-steady:0 ]; then
            row owner-audit 19103 "$size" "$(hex 7)"
        else
            row owner-audit "$((19101 + cas))" "$size" "$(hex "$((3 + cas))")"
        fi
        if [ "$step" = roll-steady ]; then
            if [ "$cas" = 0 ]; then row owner-absent 19102 0 "$(hex 4)"
            else row owner-absent 19103 0 "$(hex 7)"; fi
        fi
    done
)

node() (
    slot=$1
    epoch=1
    case $phase in reopen) epoch=2 ;; steady) epoch=3 ;; esac
    tag="slot=$slot boot=ca5e0000-0000-4000-800$epoch-$(printf '%012d' "$slot") phase=$phase"
    serial() { printf '%s\r\n' "$1"; }
    emit() { serial "DLAB_$1 $tag${2:+ $2}"; }
    emit BOOT
    case $slot in
        1) emit ROOT "id=$root1"; emit BOUND "fleet=$fleet" ;;
        2) emit ROOT "id=$root2"; emit BOUND "fleet=$fleet" ;;
        *) emit PIN "pin=$(hex "$slot")" ;;
    esac
    emit READY "layout=$base"
    if [ "$phase:$slot" = reopen:3 ]; then return; fi
    if [ "$phase" = steady ] && [ "$slot" -le 2 ]; then
        emit ACTIVE "json=$(report active "$slot")"
        emit VERIFIED
        if [ "$slot" -eq 1 ]; then probes roll-steady; emit RESTORED; fi
    elif [ "$slot" -le 2 ]; then
        emit ORIGINAL "json=$(report original "$slot")"
        if [ "$slot" -eq 1 ]; then
            if [ "$phase" = fresh ]; then probes roll-seed; else probes roll-reopen; fi
            emit CHECKED
        fi
        if [ "$phase" = reopen ]; then
            emit CLOSED
            if [ "$slot" -eq 1 ]; then probes roll-down; emit DEGRADED; fi
            emit PREPARED "json=$(report prepared "$slot")"
            emit ACTIVE "json=$(report active "$slot")"
            emit VERIFIED
            if [ "$slot" -eq 1 ]; then probes roll-refill; emit RESTORED; fi
        fi
    fi
    emit DONE
    serial 'FORGE_VM_EXIT=0'
)

boot_fixture() (
    run=$1/$phase
    mkdir -p "$run/bin"
    printf '%s,%s\n%s\n' "$cas0" "$cas1" "$actions" >"$run/bin/members"
    printf '%s\n' "$candidate" >"$run/bin/candidate"
    printf '%s,%s\n' "$root1" "$root2" >"$run/bin/roots"
    gates='go finish'
    reports=original
    if [ "$phase" = reopen ]; then
        gates="$gates cas0-cut routes-closed substitute all-active"
        reports="$reports prepared active"
    fi
    if [ "$phase" = steady ]; then
        cp -- "$1/reopen/bin/members" "$run/bin/retired-map"
        gates="$gates all-active"
        reports=active
    fi
    for marker in $gates; do : >"$run/bin/$marker"; done
    for kind in $reports; do
        for slot in 1 2; do report "$kind" "$slot" >"$run/bin/$kind-$slot"; done
    done
    host >"$run/host.log"
    for slot in 1 2 3 4 5 6 7; do
        [ "$phase:$slot" != steady:3 ] || continue
        node "$slot" >"$run/node$slot.log"
    done
)
fixture() (
    identities "$2"
    phase=fresh; boot_fixture "$1"
    phase=reopen; boot_fixture "$1"
    phase=steady; boot_fixture "$1"
)

rewrite() {
    awk "$2" "$1" >"$work/rewritten"
    mv -- "$work/rewritten" "$1"
}
# Mutate both archived and serial views so a mismatch between the two is
# insufficient to detect an invalid report.
bad_prepared() {
    rewrite "$lab/reopen/bin/prepared-1" "$1 { print }"
    rewrite "$lab/reopen/node1.log" "/^DLAB_PREPARED / $1 { print }"
}

pass='FORGE_DISPOSABLE_ROLLING_GUEST_PASS'
for leader_slot in 1 2; do
    lab=$work/leader-$leader_slot
    fixture "$lab" "$leader_slot"
    if ! sh "$verify" "$lab" >"$work/output" 2>&1 ||
        ! grep -Eq "^$pass( |$)" "$work/output"; then
        echo "rolling verifier refused positive control for leader $leader_slot" >&2
        cat "$work/output" >&2
        exit 1
    fi
done

for fault in slot-replay swapped-report bad-head generation cas-count old-pin wrong-replaced-slot \
    wrong-cas wrong-hit nonzero-miss-bytes missing-audit wrong-vm early-follower missing-substitute early-active \
    changed-root partial-report no-steady retired-log retired-disk wrong-disk wrong-steady-pin \
    reused-boot wrong-retired-map stale-active truncated-steady missed-absence wrong-absent-pin \
    old-owner-read extra-write extra-marker unexpected-steady-checked; do
    lab=$work/$fault
    cp -R -- "$work/leader-2" "$lab"
    case $fault in
        slot-replay)
            rewrite "$lab/reopen/node1.log" '/^DLAB_ORIGINAL / { sub(/ slot=1 /," slot=2 ") } { print }' ;;
        swapped-report)
            bad_prepared '{ sub(/"root_id":"[^"]+"/,"\"root_id\":\"'"$lo"'\"") }' ;;
        bad-head) bad_prepared '{ sub(/"head_sha256":"[^"]+"/,"\"head_sha256\":\"'"$(hex 91)"'\"") }' ;;
        generation) bad_prepared '{ sub(/"generation":1/,"\"generation\":2") }' ;;
        cas-count) bad_prepared '{ sub(/,"19102=[0-9a-f]+"/,"") }' ;;
        old-pin)
            bad_prepared '{ sub(/19103=[0-9a-f]+/,"'"$cas0"'") }' ;;
        wrong-replaced-slot) bad_prepared '{ sub(/"replaced_slot":0/,"\"replaced_slot\":1") }' ;;
        wrong-cas)
            rewrite "$lab/reopen/node1.log" '/ step=roll-refill / && / port=19103 / { sub(/ cas_slot=0 /," cas_slot=1 ") } { print }' ;;
        wrong-hit)
            rewrite "$lab/reopen/node1.log" '/ step=roll-down / && / port=19000 id=1 / { sub(/ mode=miss /," mode=verify "); sub(/ bytes=0 /," bytes=143641 ") } { print }' ;;
        nonzero-miss-bytes)
            rewrite "$lab/reopen/node1.log" '/ step=roll-down / && / mode=miss port=19000 id=1 / { sub(/ bytes=0 /," bytes=143641 ") } { print }' ;;
        missing-audit)
            rewrite "$lab/reopen/node1.log" '/ step=roll-refill / && / port=19103 id=8 / { next } { print }' ;;
        wrong-vm)
            rewrite "$lab/reopen/host.log" '/^HOST_CUT_/ { sub(/ slot=3 /," slot=5 ") } { print }' ;;
        early-follower)
            rewrite "$lab/reopen/host.log" '/^HOST_MARK name=prepared-1 / { sub(/prepared-1/,"prepared-2"); print; next }
                /^HOST_MARK name=prepared-2 / { sub(/prepared-2/,"prepared-1") } { print }' ;;
        missing-substitute) rm -- "$lab/reopen/bin/substitute" ;;
        early-active)
            rewrite "$lab/reopen/host.log" '/^HOST_MARK name=active-1 / { sub(/active-1/,"prepared-1"); print; next }
                /^HOST_MARK name=prepared-1 / { sub(/prepared-1/,"active-1") } { print }' ;;
        changed-root)
            # A self-consistent second boot with a different fleet enrollment.
            (hi="8$(printf '%063d' 3)"; identities 2; phase=reopen; boot_fixture "$lab") ;;
        partial-report)
            printf '%s' "$(cat "$lab/reopen/bin/active-2")" >"$lab/reopen/bin/active-2" ;;
        no-steady) mv -- "$lab/steady" "$lab/extra" ;;
        retired-log) cp -- "$lab/reopen/node3.log" "$lab/steady/node3.log" ;;
        retired-disk)
            rewrite "$lab/steady/host.log" '/^HOST_DISK slot=4 / { print "HOST_DISK slot=3 id=16777234:203 ms=100" } { print }' ;;
        wrong-disk)
            rewrite "$lab/steady/host.log" '/^HOST_DISK slot=7 / { sub(/:207 /,":212 ") } { print }' ;;
        wrong-steady-pin)
            rewrite "$lab/steady/node7.log" '/^DLAB_PIN / { sub(/pin=[0-9a-f]+/,"pin='"$(hex 3)"'") } { print }' ;;
        reused-boot)
            rewrite "$lab/steady/node7.log" '{ sub(/-8003-/,"-8002-"); print }' ;;
        wrong-retired-map)
            rewrite "$lab/steady/bin/retired-map" '{ sub(/19101=[0-9a-f]+/,"'"$candidate"'"); print }' ;;
        stale-active)
            cp -- "$lab/reopen/bin/original-1" "$lab/steady/bin/active-1"
            line=$(cat "$lab/steady/bin/active-1")
            awk -v line="$line" '/^DLAB_ACTIVE / { sub(/ json=.*/, ""); $0=$0 " json=" line "\r" } { print }' \
                "$lab/steady/node1.log" >"$work/rewritten"
            mv -- "$work/rewritten" "$lab/steady/node1.log" ;;
        truncated-steady)
            printf '%s' "$(cat "$lab/steady/node1.log")" >"$lab/steady/node1.log" ;;
        missed-absence)
            rewrite "$lab/steady/node1.log" '/ mode=owner-absent port=19102 id=8 / { next } { print }' ;;
        wrong-absent-pin)
            rewrite "$lab/steady/node1.log" '/ mode=owner-absent port=19103 id=2 / { sub(/pin=[0-9a-f]+/,"pin='"$(hex 4)"'") } { print }' ;;
        old-owner-read)
            rewrite "$lab/steady/node1.log" '/ mode=owner-audit port=19103 id=1 / { sub(/ port=19103 /," port=19101 "); sub(/pin=[0-9a-f]+/,"pin='"$(hex 3)"'") } { print }' ;;
        extra-write)
            rewrite "$lab/steady/node1.log" '/ mode=verify port=19000 id=1 / { line=$0; sub(/ mode=verify /," mode=seed ",line); print line } { print }' ;;
        extra-marker) : >"$lab/steady/bin/replace-again" ;;
        unexpected-steady-checked)
            boot=$(awk '/^DLAB_BOOT / { for (i=1;i<=NF;i++) if ($i ~ /^boot=/) { sub(/^boot=/,"",$i); print $i; exit } }' \
                "$lab/steady/node1.log")
            awk -v boot="$boot" '/^DLAB_RESTORED / { printf "DLAB_CHECKED slot=1 boot=%s phase=steady\r\n", boot } { print }' \
                "$lab/steady/node1.log" >"$work/rewritten"
            mv -- "$work/rewritten" "$lab/steady/node1.log" ;;
    esac
    rc=0
    sh "$verify" "$lab" >"$work/output" 2>&1 || rc=$?
    if [ "$rc" -ne 1 ] || grep -Eq "^$pass( |$)" "$work/output"; then
        echo "unexpected rolling verifier result for $fault (exit $rc)" >&2
        cat "$work/output" >&2
        exit 1
    fi
done
echo 'disposable rolling transcript controls passed'
