#!/bin/bash
# Fabricate the paired host/guest frames. Use the parent synthetic outage rows as a parser positive control; never treat these as a VM result.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
growth=$here/../..
[ "$#" = 1 ] && [ -x "$1" ] || { echo 'usage: transcripts.sh BUILT_DUAL_HOST' >&2; exit 2; }
mock=$(mktemp -d "${TMPDIR:-/tmp}/forge-dual-transcript.XXXXXX")
trap 'rm -r -- "$mock"' EXIT
cp -- "$1" "$mock/dual-host"
mkdir "$mock/inputs"
cp -- "$growth/outage-evidence.sh" "$mock/inputs/"
fail() { echo "$*" >&2; exit 1; }
boot() { printf '00000000-0000-0000-000%d-%012d' "$1" "$2"; }
hash=$(printf '%0205d' 0 | shasum -a 256 | cut -d ' ' -f 1)
encoded=$(printf '%0205d' 0 | base64)
held=$(awk '$1==255{print $2}' "$here/tools/placement.tsv")
pending=$(awk '$1==254{print $2}' "$here/tools/placement.tsv")
routed() {
    printf '{"count":%d,"event":"summary","first":%d,"mode":"%s","passed":true,"ports":[19000,19000],"schema":"forge-quorum-growth-probe-v1","verified_bytes":%d,"verified_items":%d,"verified_routes":%d}\n' \
        "$3" "$2" "$1" "$((262144 * $3))" "$3" "$((2 * $3))"
}
status() { printf '{"state":"active","generation":2,"objects":10,"actions":10,"acks":2,"repairs":%d}\n' "$1"; }
direct='{"count":10,"event":"summary","first":254,"last":263,"mode":"guest-direct","moved_items":8,"new_owner_ids":["%064d","%064d","%064d"],"new_ports":[19104,19105,19106],"old_owner_ids":["%064d","%064d","%064d"],"old_ports":[19101,19102,19103],"passed":true,"schema":"forge-quorum-growth-probe-v1","verified_bytes":3932160,"verified_copies":30,"verified_items":10,"weight":1}\n'
block() {
    name=$1; shift
    printf 'DUAL_REPORT %s\n' "$name"
    "$@"
    printf 'DUAL_REPORT_END %s\n' "$name"
}
outage() { sh "$growth/test-outage-evidence.sh" --emit-pooled; }
control() {
    printf 'DUAL_BOOTSTRAP sha=%s data=%s\n' "$hash" "$encoded"
    if [ "$phase" = fresh ]; then
        block seed routed seed 255 1
        printf 'DUAL_PENDING revision=70 sha=%s\n' "$pending"
        printf 'DUAL_PREFIX port=9001 wire_bytes=16384\nDUAL_ARM port=9001\n'
        printf 'DUAL_INTERRUPTED port=9001 kind=io\nDUAL_RETRY port=9002 bytes=131072 id=255 sha256=%s\n' "$held"
        block pending-write routed seed 254 1
        for owner in {1..6}; do printf 'DUAL_COPY owner=%d id=254 bytes=131072 sha256=%s\n' "$owner" "$pending"; done
        printf 'DUAL_PENDING_WRITE revision=70\nDUAL_COMMITTED revision=78 sha=%s\n' "$held"
        block outage outage
        block status-six status 6
        echo 'DUAL_DEBT count=6'
        block status-zero status 0
        echo 'DUAL_DEBT count=0'
    else
        printf 'DUAL_COLD revision=78 sha=%s\n' "$held"
        block cold routed verify 254 10
        block status-zero status 0
    fi
    block direct printf "$direct" 4 5 6 1 2 3
    block relay printf '%s\n' 'LAB_RELAY_READY role=control' \
        'LAB_RELAY_ACCEPT id=1 client=127.0.0.1:9001' \
        'LAB_RELAY_CONNECT id=1 client=127.0.0.1:9001 backend=203.0.113.12:19000' \
        'LAB_RELAY_CLOSED id=1 kind=Fenced' \
        'LAB_RELAY_ACCEPT id=2 client=127.0.0.1:9002' \
        'LAB_RELAY_CONNECT id=2 client=127.0.0.1:9002 backend=203.0.113.11:19000' \
        'LAB_RELAY_CLOSED id=2 kind=Eof' \
        'LAB_RELAY_ACCEPT id=3 client=127.0.0.1:9003' \
        'LAB_RELAY_CONNECT id=3 client=127.0.0.1:9003 backend=203.0.113.11:19000'
    printf 'DUAL_CONTROL_COMPLETE boot=%s\n' "$boot_id"
}
peer() {
    if [ "$slot" -le 7 ]; then
        label=OWNER n=$((slot-1))
        endpoint=192.0.2.$((4*n-2)):$((19100+n))
    else
        label=VOTER n=$((slot-7))
        endpoint=http://198.51.100.$((n+1)):$((19200+n))
    fi
    if [ "$label" = VOTER ]; then
        printf 'VOTER_IDENTITY slot=%d phase=%s cluster=801 member=90%d\n' "$n" "$phase" "$n"
    fi
    printf '%s_READY slot=%d phase=%s boot=%s endpoint=%s\n' "$label" "$n" "$phase" "$boot_id" "$endpoint"
    if [ "$phase" = fresh ] && { [ "$slot" = 7 ] || [ "$slot" = 10 ]; }; then
        printf '%s_OFFLINE slot=%d phase=%s boot=%s endpoint=%s pid=301 birth=3 status=137\n' "$label" "$n" "$phase" "$boot_id" "$endpoint"
        if [ "$label" = VOTER ]; then
            printf 'VOTER_IDENTITY slot=%d phase=%s cluster=801 member=90%d\n' "$n" "$phase" "$n"
        fi
        printf '%s_REJOINED slot=%d phase=%s boot=%s endpoint=%s pid=401 birth=4\n' "$label" "$n" "$phase" "$boot_id" "$endpoint"
    fi
}
router() {
    printf 'DUAL_ROUTER slot=%d boot=%s sha=%s parent=71:1 first=81:2 second=91:3 listener=socket:[501]\n' "$slot" "$boot_id" "$hash"
    if [ "$phase" = fresh ]; then
        [ "$slot" = 11 ] || return 0
        for marker in HELD PROVED; do
            printf 'DUAL_A_%s boot=%s parent=71:1 survivor=91:3 retired=81:2 listener=socket:[501]\n' "$marker" "$boot_id"
        done
        printf 'DUAL_A_REPLACED boot=%s survivor=91 replacement=101\n' "$boot_id"
    else echo 'QUORUM_GROWTH 10.40 probe_complete role=routed mode=verify first=254 count=10'
    fi
    printf 'DUAL_ROUTER_COMPLETE slot=%d boot=%s\n' "$slot" "$boot_id"
}
executable_receipts() {
    case "$slot" in
        1) set -- forge-service quorum-growth-probe etcdctl client relay ;;
        [2-7]) set -- forge-service ;;
        8|9|10) set -- etcd etcdctl ;;
        11|12)
            set -- forge-service etcdctl relay
            if [ "$phase" = reopen ]; then set -- "$@" quorum-growth-probe; fi ;;
    esac
    for executable in "$@"; do
        awk -v name="$executable" '$1 == name {printf "DUAL_EXEC name=%s bytes=%s sha=%s\n",$1,$2,$3}' "$dir/bin/executables"
    done
}
for phase in fresh reopen; do
    generation=1
    if [ "$phase" = reopen ]; then generation=2; fi
    dir="$mock/$phase"
    mkdir -p "$dir/bin"
    printf '%0205d' 0 >"$dir/bin/catalog.conf"
    for executable in forge-service quorum-growth-probe etcd etcdctl client relay; do
        printf '%s %s %s\n' "$executable" "${#executable}" "$(printf '%s' "$executable" | shasum -a 256 | cut -d ' ' -f 1)"
    done >"$dir/bin/executables"
    for slot in {1..12}; do
        boot_id=$(boot "$generation" "$slot")
        {
            printf 'DUAL_BOOT slot=%d phase=%s boot=%s\n' "$slot" "$phase" "$boot_id"
            executable_receipts
            case "$slot" in
                1) control;;
                11|12) router;;
                *) peer;;
            esac
            if [ "$phase/$slot" != fresh/12 ]; then echo FORGE_VM_EXIT=0; fi
        } >"$dir/node$slot.log"
    done
    {
        printf 'HOST_PHASE phase=%s\n' "$phase"
        for slot in {1..12}; do printf 'HOST_DISK slot=%d id=1:%d\n' "$slot" "$slot"; done
        printf 'HOST_MARK name=%s\n' peers-ready bootstrap-ready go
        if [ "$phase" = fresh ]; then
            echo 'HOST_MARK name=arm-a'
            echo 'HOST_CUT_REQUEST slot=12'
            printf 'HOST_B_STOP slot=12 boot=%s\n' "$(boot 1 12)"
            printf 'HOST_MARK name=%s\n' router-b-stopped check-a resume-a a-replaced \
                offline offline-confirmed rejoin-owner owner-confirmed rejoin-voter voter-confirmed
        fi
        echo 'HOST_MARK name=stop'
        for slot in {1..12}; do
            digest=$(shasum -a 256 "$dir/node$slot.log" | cut -d ' ' -f 1)
            printf 'HOST_CONSOLE slot=%d boot=%s sha=%s\n' "$slot" "$(boot "$generation" "$slot")" "$digest"
        done
        for slot in {1..4}; do printf 'HOST_LAN slot=%d sent=1 drops=0 retries=0 isolated=0\n' "$slot"; done
        printf 'HOST_COMPLETE phase=%s\n' "$phase"
    } | awk '{print $0, "ms=" NR * 10}' >"$dir/host.log"
done
# The stage input digests are exercised separately in the archive staging check.
(cd "$mock" && shasum -a 256 dual-host inputs/* fresh/bin/* >inputs.sha256 && shasum -a 256 reopen/bin/* >phase-inputs.sha256)
"$here/verify.sh" "$mock" | tee "$mock/positive"
grep -q '^DUAL_VERIFIED ' "$mock/positive"
unexpected=0
rejected() {
    target=$1 pattern=$2 headline=$3 reason=$4 rebind=${5:-auto}
    cp -- "$mock/$target" "$mock/saved"
    sed -i '' "$pattern" "$mock/$target"
    # For semantic negatives, give the tampered content a matching digest
    # so the tested defense must detect the defect beyond the hash check.
    digest_file=
    if [[ "$target" =~ ^(fresh|reopen)/node([1-9][0-9]?)\.log$ && ( "$reason" != 'expected host row HOST_CONSOLE' || "$rebind" = yes ) ]]; then
        phase=${BASH_REMATCH[1]} slot=${BASH_REMATCH[2]}
        digest_file="$mock/$phase/host.log"
        cp -- "$digest_file" "$mock/saved-host"
        digest=$(shasum -a 256 "$mock/$target" | cut -d ' ' -f 1)
        sed -i '' "/^HOST_CONSOLE slot=$slot /s/sha=[a-f0-9]*/sha=$digest/" "$digest_file"
    fi
    if "$here/verify.sh" "$mock" >"$mock/refusal" 2>&1; then
        printf 'accepted %s\n' "$headline" >&2
        unexpected=1
    elif ! grep -Fq "$reason" "$mock/refusal"; then
        printf 'wrong refusal for %s\n' "$headline" >&2
        cat "$mock/refusal" >&2
        unexpected=1
    else
        printf 'rejected %s\n' "$headline"
    fi
    mv -- "$mock/saved" "$mock/$target"
    if [ -n "$digest_file" ]; then mv -- "$mock/saved-host" "$digest_file"; fi
}
rejected fresh/node1.log '/"event":"outage_cas_ack"/{s/"write_port":19000/"write_port":19001/;}' 'misrouted outage acknowledgement' 'wrong write_port'
rejected fresh/node1.log '/DUAL_COPY owner=6 /d' 'false six-copy coverage' 'pending write proof mismatch'
rejected fresh/node11.log '/DUAL_A_PROVED /s/survivor=91:3/survivor=91:4/' 'replacement masquerading as original A worker' 'invalid surviving worker proof'
rejected fresh/node12.log '$a\
FORGE_VM_EXIT=0
' 'clean shutdown substituted for the forced B loss' 'wrong final state at slot 12'
rejected reopen/node1.log '/DUAL_COLD /s/revision=78/revision=79/' 'different cold placement revision' 'cold reopen evidence differs'
rejected reopen/host.log '/HOST_DISK slot=12 /s/id=1:12/id=1:77/' 'different cold disk' 'cold reopen evidence differs'
rejected reopen/node11.log '/probe_complete /d' 'missing cold direct-router receipt' 'missing cold route proof at slot 11'
rejected reopen/node4.log '/FORGE_VM_EXIT=/s/0$/1/' 'failed guest shutdown' 'wrong final state at slot 4'
rejected reopen/node10.log '/VOTER_IDENTITY /s/member=903/member=913/' 'different returning voter' 'cold reopen evidence differs'
rejected reopen/node4.log 's/0000-0002-000000000004/0000-0003-000000000004/g' 'different successful boot at one slot' 'expected host row HOST_CONSOLE' yes
rejected reopen/node4.log '/OWNER_READY /i\
an unrelated successful same-slot console
' 'same boot with different console bytes' 'expected host row HOST_CONSOLE'
# Renumber the later valid sockets to insert one fully identified accept.
# Its result still carries the right A endpoint in the extra-connect case.
extra='/LAB_RELAY_.* id=3 /s/id=3/id=4/; /LAB_RELAY_.* id=2 /s/id=2/id=3/'
rejected fresh/node1.log "$extra"$'\n/LAB_RELAY_ACCEPT id=3 /i\\\nLAB_RELAY_ACCEPT id=2 client=127.0.0.1:9990\\\nLAB_RELAY_CONNECT id=2 client=127.0.0.1:9990 backend=203.0.113.11:19000\n' 'intervening connection on A' 'retry not consecutive'
rejected fresh/node1.log "$extra"$'\n/LAB_RELAY_ACCEPT id=3 /i\\\nLAB_RELAY_ACCEPT id=2 client=127.0.0.1:9990\\\nLAB_RELAY_REFUSED id=2 client=127.0.0.1:9990 kind=ConnectionRefused\n' 'intervening refused connection' 'retry not consecutive'
rejected fresh/node1.log '/LAB_RELAY_CLOSED id=1 /a\
LAB_RELAY_CLOSED id=1 kind=ConnectionReset
' 'contradictory original terminal' 'duplicate or unconnected relay terminal'
rejected fresh/node1.log '/LAB_RELAY_CLOSED id=2 /d' 'missing retry terminal' 'relay cannot prove B-to-A retry'
rejected fresh/node1.log '/DUAL_COPY owner=6 /{h;d;}; /DUAL_PENDING_WRITE /G' 'copy reported after publication' 'out of order: DUAL_PENDING_WRITE'
rejected fresh/node7.log '/OWNER_OFFLINE /{h;d;}; /OWNER_REJOINED /G' 'owner rejoin precedes offline witness' 'out of order: OWNER_REJOINED'
rejected fresh/node10.log '/VOTER_OFFLINE /{h;d;}; /VOTER_REJOINED /G' 'voter rejoin precedes offline witness' 'out of order: VOTER_REJOINED'
rejected fresh/node2.log '/DUAL_EXEC name=forge-service /s/sha=./sha=x/' 'wrong copied binary digest' 'verified executable set differs at slot 2'
rejected reopen/node9.log '/DUAL_EXEC name=etcdctl /d' 'required voter client missing' 'verified executable set differs at slot 9'
rejected fresh/node11.log '/DUAL_EXEC name=relay /{h;d;}; /DUAL_ROUTER /G' 'tool receipt after router readiness' 'out of order: DUAL_ROUTER'
test "$unexpected" = 0
