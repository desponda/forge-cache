#!/bin/sh
# Synthetic transcript controls. Never use these rows as rehearsal evidence.
set -eu
umask 077
export LC_ALL=C

here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
[ "$#" -le 1 ] || { echo 'usage: tests/verify.sh [VERIFIER]' >&2; exit 2; }
verify=${1-"$here/../verify.sh"}
[ -f "$verify" ] || { echo "missing transcript verifier: $verify" >&2; exit 2; }
work=$(mktemp -d "${TMPDIR:-/tmp}/forge-disposable-verify.XXXXXXXX")
trap 'rm -rf -- "$work"' 0
trap 'exit 1' HUP INT TERM

pin() {
    digit=$1
    case "$fault:$phase:$digit" in
        duplicate-pin:*:6) digit=5 ;;
        changed-pin:reopen:6) digit=7 ;;
    esac
    printf '%064d' "$digit"
}

host() (
    ms=0
    event() { printf '%s ms=%s\n' "$*" "$ms"; ms=$((ms + 50)); }
    event "HOST_PHASE phase=$phase"
    for i in 1 2 3 4 5 6; do
        inode=$((200 + i))
        if [ "$fault:$phase:$i" = changed-disk:reopen:5 ]; then inode=305; fi
        event "HOST_DISK slot=$i id=16777234:$inode"
    done
    event "HOST_MARK name=members"
    event "HOST_MARK name=go"
    if [ "$phase" = reopen ]; then
        event "HOST_CUT_REQUEST slot=5"
        if [ "$fault" = early-cut-marker ]; then event "HOST_MARK name=ac0-cut"; fi
        event "HOST_CUT_CONFIRMED slot=5"
        if [ "$fault" != early-cut-marker ]; then event "HOST_MARK name=ac0-cut"; fi
        event "HOST_MARK name=routes-closed"
    fi
    event "HOST_MARK name=finish"
    event "HOST_LAN sent=3127 drops=0 retries=2"
    event "HOST_COMPLETE phase=$phase"
)

probes() (
    step=$1
    probe() {
        where=$1 kind=$2 copied=$3 member=$4
        case "$fault:$step:$record:$where" in
            missing-cold:reopen:8:19001) return ;;
            false-hit:down:12:19001) kind=verify; copied=$bytes ;;
            false-miss:down:8:19000) kind=miss; copied=0 ;;
            wrong-audit-pin:down:1:19101) member=$(pin 4) ;;
        esac
        extra=
        if [ "$fault:$step:$record:$where" = malformed-probe:reopen:2:19000 ]; then
            extra=' bytes=156056'
        fi
        serial "DLAB_PROBE $tag step=$step mode=$kind port=$where id=$record ac_slot=$ac cas_slot=$cas bytes=$copied pin=$member$extra"
    }
    for record in 1 2 8 12; do
        case "$record" in
            1)  ac=0 cas=0 bytes=143641 ;;
            2)  ac=1 cas=1 bytes=156056 ;;
            8)  ac=1 cas=0 bytes=172554 ;;
            12) ac=0 cas=1 bytes=184722 ;;
        esac
        if [ "$step" = fresh ]; then
            probe "$((19000 + cas))" seed "$bytes" -
        fi
        if [ "$step:$ac" = down:0 ]; then
            probe 19000 miss 0 -
            probe 19001 miss 0 -
        else
            probe 19000 verify "$bytes" -
            probe 19001 verify "$bytes" -
        fi
        probe "$((19101 + cas))" owner-audit "$bytes" "$(pin "$((3 + cas))")"
    done
)

node() (
    slot=$1
    epoch=1
    if [ "$phase" = reopen ]; then epoch=2; fi
    boot_slot=$slot
    case "$fault:$phase:$slot" in
        reused-boot:reopen:6) epoch=1 ;;
        duplicate-boot:reopen:4) boot_slot=3 ;;
    esac
    boot=$(printf 'ca5e0000-0000-4000-800%d-%012d' "$epoch" "$boot_slot")
    tag="slot=$slot boot=$boot phase=$phase"
    serial() { printf '%s\r\n' "$1"; }
    serial '[    0.001000] synthetic guest boot'
    serial "DLAB_BOOT $tag"
    if [ "$slot" -ge 3 ]; then serial "DLAB_PIN $tag pin=$(pin "$slot")"; fi
    layout=$(printf '%064d' 89)
    serial "DLAB_READY $tag layout=$layout"
    if [ "$slot" = 1 ]; then
        probes "$phase"
        serial "DLAB_CHECKED $tag"
    fi
    if [ "$phase" = reopen ]; then
        case "$slot" in
            1|2)
                if [ "$fault:$slot" != missing-closure:2 ]; then
                    serial "DLAB_CLOSED $tag"
                fi
                if [ "$slot" = 1 ]; then
                    probes down
                    serial "DLAB_DEGRADED $tag"
                fi
                ;;
            5) [ "$fault" = stopped-guest-done ] || exit 0 ;;
        esac
    fi
    serial "DLAB_DONE $tag"
    serial 'FORGE_VM_EXIT=0'
)

fixture() (
    lab=$1 fault=$2
    for phase in fresh reopen; do
        run="$lab/$phase"
        mkdir -p "$run/bin"
        printf '19101=%s,19102=%s\n19201=%s,19202=%s\n' \
            "$(pin 3)" "$(pin 4)" "$(pin 5)" "$(pin 6)" >"$run/bin/members"
        for marker in go finish; do : >"$run/bin/$marker"; done
        if [ "$phase" = reopen ]; then
            for marker in ac0-cut routes-closed; do : >"$run/bin/$marker"; done
        fi
        host >"$run/host.log"
        for slot in 1 2 3 4 5 6; do node "$slot" >"$run/node$slot.log"; done
    done
)

lab=$work/lab
fixture "$lab" clean
if ! sh "$verify" "$lab" >"$work/output" 2>&1; then
    echo 'verifier refused the complete two-phase CRLF fixture' >&2
    cat "$work/output" >&2
    exit 1
fi
for fault in reused-boot duplicate-boot duplicate-pin changed-pin changed-disk \
    early-cut-marker missing-closure stopped-guest-done missing-cold \
    false-hit false-miss wrong-audit-pin malformed-probe; do
    lab="$work/$fault"
    fixture "$lab" "$fault"
    rc=0
    sh "$verify" "$lab" >"$work/output" 2>&1 || rc=$?
    if [ "$rc" -ne 1 ]; then
        echo "expected verifier rejection for $fault (exit 1), got $rc" >&2
        cat "$work/output" >&2
        exit 1
    fi
done
sh "$here/bazel.sh"
echo 'disposable transcript controls passed'
