#!/bin/sh
# Synthetic transcript controls. Never use these rows as rehearsal evidence.
set -eu
umask 077
LC_ALL=C; export LC_ALL

here=$(CDPATH= cd "$(dirname "$0")" && pwd)
[ "$#" -le 1 ] || { echo 'usage: tests/bazel.sh [VERIFIER]' >&2; exit 2; }
verify=${1-"$here/../bazel/verify.sh"}
[ -f "$verify" ] && [ ! -L "$verify" ] || { echo "missing verifier: $verify" >&2; exit 2; }
work=$(mktemp -d "${TMPDIR:-/tmp}/forge-disposable-bazel-verify.XXXXXXXX")
case $work in /*) ;; *) work=$PWD/$work ;; esac
trap 'rm -rf "$work"' 0
trap 'exit 1' HUP INT TERM

fail() { printf 'disposable Bazel transcript controls: %s\n' "$*" >&2; exit 1; }
pin() { printf '%064d' "$1"; }
uuid() { printf 'ca5e0000-0000-4000-8000-%012d' "$1"; }
hash_line() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi
}
fixture_hash_line() {
    case ${1##*/} in
        bazel) printf '%s  %s\n' "$pin_hash" "$1" ;;
        *) hash_line "$1" ;;
    esac
}
hash_file() {
    if command -v sha256sum >/dev/null 2>&1; then set -- $(sha256sum "$1"); else set -- $(shasum -a 256 "$1"); fi
    printf '%s\n' "$1"
}
layout_for_members() (
    members=$1
    body=$work/layout-body
    sealed=$work/layout-sealed
    {
        printf 'forge-disposable-layout-v1\n'
        awk 'NR==1 {print "cas " $0} NR==2 {print "actions " $0} END {if (NR != 2) exit 1}' "$members"
    } >"$body"
    body_sha=$(hash_file "$body")
    { cat "$body"; printf 'sha256 %s\n' "$body_sha"; } >"$sealed"
    hash_file "$sealed"
)
real_sha256sum=$(command -v sha256sum || true)
real_shasum=$(command -v shasum || true)
pin_hash=2d86d36db0c9af15747ff02a80e6db11a45d68f868ea8f62f489505c474f0099
expected_revision=076398954a84a529dce9e3e2ee247195230e4f4e

# The verifier fixture uses tiny stand-in bytes. Map only the exact staged
# stand-in to the production Bazel digest; changed bytes use the real hasher.
mkdir "$work/hash-bin"
for tool in sha256sum shasum; do
    case $tool in
        sha256sum) real_path=$real_sha256sum ;;
        shasum) real_path=$real_shasum ;;
    esac
    [ -n "$real_path" ] || continue
    cat >"$work/hash-bin/$tool" <<'SH'
#!/bin/sh
last=
for arg do last=$arg; done
if [ "${last##*/}" = bazel ] && cmp -s "$last" "$FORGE_SYNTHETIC_BAZEL"; then
    printf '%s  %s\n' "$FORGE_PIN_HASH" "$last"
    exit 0
fi
exec "$FORGE_REAL_HASH" "$@"
SH
    chmod 700 "$work/hash-bin/$tool"
done
verify_fixture() {
    lab=$1
    revision=${2-$expected_revision}
    retained_sha256=${3-$(hash_file "$lab/inputs.sha256")}
    PATH="$work/hash-bin:$PATH" FORGE_PIN_HASH="$pin_hash" \
        FORGE_SYNTHETIC_BAZEL="$work/pinned-bazel-fixture" \
        FORGE_REAL_HASH="${real_sha256sum:-$real_shasum}" \
        sh "$verify" "$lab" "$revision" "$retained_sha256"
}

host_log() (
    phase=$1 ms=0
    event() { printf '%s ms=%s\n' "$*" "$ms"; ms=$((ms + 25)); }
    event "HOST_PHASE phase=$phase"
    for slot in 1 2 3 4 5 6 7; do event "HOST_DISK slot=$slot id=16777234:$((200 + slot))"; done
    event 'HOST_MARK name=members'
    event 'HOST_MARK name=go'
    if [ "$phase" = reopen ]; then
        event 'HOST_CUT_REQUEST slot=3'
        event 'HOST_CUT_CONFIRMED slot=3'
        event 'HOST_MARK name=cas0-cut'
        event 'HOST_MARK name=routes-closed'
    fi
    event 'HOST_MARK name=finish'
    event 'HOST_LAN sent=4096 drops=0 retries=0'
    event "HOST_COMPLETE phase=$phase"
)

node_log() (
    phase=$1 slot=$2
    phase_number=1
    [ "$phase" = fresh ] || phase_number=2
    [ "$phase" = restored ] && phase_number=3
    boot=$(uuid "$((phase_number * 100 + slot))")
    tag="slot=$slot boot=$boot phase=$phase"
    emit() { printf 'DLAB_%s %s%s\r\n' "$1" "$tag" "${2:+ $2}"; }
    emit BOOT
    case $slot in
        3) emit PIN "pin=$(pin 3)" ;;
        4) emit PIN "pin=$(pin 4)" ;;
        5) emit PIN "pin=$(pin 5)" ;;
        6) emit PIN "pin=$(pin 6)" ;;
    esac
    emit READY "layout=$layout_hash"
    if [ "$slot" = 7 ]; then
        case $phase in
            fresh) emit BAZEL 'mode=seed first=2,0 second=0,2'; emit CHECKED ;;
            reopen)
                emit BAZEL 'mode=warm first=0,2 second=0,2'
                emit CHECKED
                emit BAZEL 'mode=down first=1,1 second=1,1'
                emit DEGRADED
                ;;
            restored) emit BAZEL 'mode=return first=0,2 second=0,2'; emit CHECKED ;;
        esac
    elif [ "$phase" = reopen ] && { [ "$slot" = 1 ] || [ "$slot" = 2 ]; }; then
        emit CLOSED
    fi
    if [ "$phase:$slot" != reopen:3 ]; then
        emit DONE
        printf 'FORGE_VM_EXIT=0\r\n'
    fi
)

seal_phase() (
    dir=$1
    cd "$dir"
    : >evidence.sha256
    for name in host.log node1.log node2.log node3.log node4.log node5.log node6.log node7.log bin/*; do
        fixture_hash_line "$name" >>evidence.sha256
    done
)
seal_inputs() (
    cd "$1"
    : >inputs.sha256
    for name in Image initrd host source-commit; do hash_line "$name" >>inputs.sha256; done
    for phase in fresh reopen restored; do
        for name in BUILD.bazel bazel bazel-run.sh bootstrap.sh client.sh fixture.sh forge-service probe.sh quorum-probe refusal-proof relay rootfs.tgz run.sh; do
            fixture_hash_line "$phase/bin/$name" >>inputs.sha256
        done
    done
)

fixture() (
    lab=$1
    mkdir -p "$lab"
    for name in Image initrd host; do printf 'synthetic %s\n' "$name" >"$lab/$name"; done
    printf '%s\n' '076398954a84a529dce9e3e2ee247195230e4f4e' >"$lab/source-commit"
    for phase in fresh reopen restored; do
        dir=$lab/$phase
        mkdir -p "$dir/bin"
        for name in BUILD.bazel bazel bazel-run.sh bootstrap.sh client.sh fixture.sh forge-service probe.sh quorum-probe refusal-proof relay rootfs.tgz run.sh; do
            printf 'staged %s\n' "$name" >"$dir/bin/$name"
        done
        printf '19101=%s,19102=%s\n19201=%s,19202=%s\n' \
            "$(pin 3)" "$(pin 4)" "$(pin 5)" "$(pin 6)" >"$dir/bin/members"
        if [ "$phase" = fresh ]; then layout_hash=$(layout_for_members "$dir/bin/members"); fi
        : >"$dir/bin/go"
        : >"$dir/bin/finish"
        if [ "$phase" = reopen ]; then
            : >"$dir/bin/cas0-cut"
            : >"$dir/bin/routes-closed"
        fi
        host_log "$phase" >"$dir/host.log"
        for slot in 1 2 3 4 5 6 7; do node_log "$phase" "$slot" >"$dir/node$slot.log"; done
        seal_phase "$dir"
    done
    seal_inputs "$lab"
)

rewrite() {
    file=$1 program=$2
    awk "$program" "$file" >"$work/rewritten"
    mv "$work/rewritten" "$file"
}
reject() {
    label=$1 lab=$2
    rc=0
    verify_fixture "$lab" >"$work/output" 2>&1 || rc=$?
    [ "$rc" -eq 1 ] || { cat "$work/output" >&2; fail "$label should be rejected with exit 1 (got $rc)"; }
}

fixture "$work/clean"
printf 'staged bazel\n' >"$work/pinned-bazel-fixture"
# This synthetic positive uses the digest retained from its own generated
# manifest. It checks verifier consistency, not independent lab provenance.
if ! verify_fixture "$work/clean" >"$work/output" 2>&1; then
    cat "$work/output" >&2
    fail 'verifier refused complete three-phase CRLF fixture'
fi
grep -Fq 'FORGE_DISPOSABLE_BAZEL_TRANSCRIPT_PASS ' "$work/output" || fail 'missing transcript pass receipt'

lab=$work/wrong-ready-layout
fixture "$lab"
wrong_layout=$(pin 98)
for phase in fresh reopen restored; do
    for slot in 1 2 3 4 5 6 7; do
        rewrite "$lab/$phase/node$slot.log" \
            '{ sub(/layout=[0-9a-f]+/,"layout='"$wrong_layout"'"); print }'
    done
    seal_phase "$lab/$phase"
done
reject wrong-ready-layout "$lab"

lab=$work/wrong-expected-revision
fixture "$lab"
if verify_fixture "$lab" 0000000000000000000000000000000000000000 >"$work/output" 2>&1; then
    fail 'wrong expected service revision was accepted'
fi

lab=$work/wrong-retained-input-digest
fixture "$lab"
if verify_fixture "$lab" "$expected_revision" 0000000000000000000000000000000000000000000000000000000000000000 >"$work/output" 2>&1; then
    fail 'wrong operator-retained input digest was accepted'
fi

# Both proposal-root orders are legal. Check the guest's POSIX shell path.
(
    . "$here/../bazel/live.sh"
    lower=$(pin 10)
    higher=$(pin 11)
    [ "$(live_prepare_leader "$lower" "$higher")" = 1 ] &&
        [ "$(live_prepare_leader "$higher" "$lower")" = 2 ] ||
        fail 'Bazel live prepare chose the wrong proposal root'
)

lab=$work/wrong-counts
fixture "$lab"
rewrite "$lab/reopen/node7.log" 'sub("first=1,1", "first=1,0") { print }'
seal_phase "$lab/reopen"
reject wrong-counts "$lab"

lab=$work/missing-client-result
fixture "$lab"
rewrite "$lab/restored/node7.log" '/mode=return/ { next } { print }'
seal_phase "$lab/restored"
reject missing-client-result "$lab"

lab=$work/mismatched-restored-result
fixture "$lab"
rewrite "$lab/restored/node7.log" 'sub("mode=return first=0,2", "mode=return first=1,2") { print }'
seal_phase "$lab/restored"
reject mismatched-restored-result "$lab"

lab=$work/cut-wrong-owner
fixture "$lab"
rewrite "$lab/reopen/host.log" 'sub("HOST_CUT_CONFIRMED slot=3", "HOST_CUT_CONFIRMED slot=4") { print }'
seal_phase "$lab/reopen"
reject cut-wrong-owner "$lab"

lab=$work/early-down
fixture "$lab"
rewrite "$lab/reopen/node7.log" '/mode=down/ { held=$0; next } /DLAB_CHECKED/ { print held; print; next } { print }'
seal_phase "$lab/reopen"
reject early-down "$lab"

lab=$work/swapped-warm-down
fixture "$lab"
rewrite "$lab/reopen/node7.log" '/mode=warm/ { sub("mode=warm first=0,2 second=0,2", "mode=down first=1,1 second=1,1"); print; next } /mode=down/ { sub("mode=down first=1,1 second=1,1", "mode=warm first=0,2 second=0,2"); print; next } { print }'
seal_phase "$lab/reopen"
reject swapped-warm-down "$lab"

lab=$work/duplicate-boot
fixture "$lab"
fresh_boot=$(awk '/^DLAB_BOOT / { for (i=1;i<=NF;i++) if ($i ~ /^boot=/) {sub(/^boot=/,"",$i); print $i; exit} }' "$lab/fresh/node7.log")
rewrite "$lab/restored/node7.log" 'sub(/boot=[^ ]+/, "boot='"$fresh_boot"'") { print }'
seal_phase "$lab/restored"
reject duplicate-boot "$lab"

lab=$work/missing-cut-marker
fixture "$lab"
rm "$lab/reopen/bin/cas0-cut"
seal_phase "$lab/reopen"
reject missing-cut-marker "$lab"

lab=$work/extra-report
fixture "$lab"
reopen_boot=$(awk '/^DLAB_BOOT / { for (i=1;i<=NF;i++) if ($i ~ /^boot=/) {sub(/^boot=/,"",$i); print $i; exit} }' "$lab/reopen/node7.log")
printf 'DLAB_REPORT slot=7 boot=%s phase=reopen\r\n' "$reopen_boot" >>"$lab/reopen/node7.log"
seal_phase "$lab/reopen"
reject extra-report "$lab"

lab=$work/tampered-seal
fixture "$lab"
printf 'tampered\n' >>"$lab/fresh/node7.log"
reject tampered-seal "$lab"

lab=$work/tampered-input
fixture "$lab"
printf 'altered Bazel\n' >>"$lab/reopen/bin/bazel"
reject tampered-input "$lab"

lab=$work/coordinated-bazel-replacement
fixture "$lab"
for phase in fresh reopen restored; do
    printf 'replacement Bazel\n' >"$lab/$phase/bin/bazel"
    seal_phase "$lab/$phase"
done
seal_inputs "$lab"
reject coordinated-bazel-replacement "$lab"

lab=$work/missing-reopen-relay
fixture "$lab"
rm "$lab/reopen/bin/relay"
awk '$0 !~ /  reopen\/bin\/relay$/ { print }' "$lab/inputs.sha256" >"$work/inputs.sha256"
mv "$work/inputs.sha256" "$lab/inputs.sha256"
awk '$0 !~ /  bin\/relay$/ { print }' "$lab/reopen/evidence.sha256" >"$work/evidence.sha256"
mv "$work/evidence.sha256" "$lab/reopen/evidence.sha256"
reject missing-reopen-relay "$lab"

lab=$work/replaced-relay
fixture "$lab"
printf 'different relay bytes\n' >"$lab/reopen/bin/relay"
seal_phase "$lab/reopen"
seal_inputs "$lab"
reject replaced-relay "$lab"

lab=$work/bad-source-commit
fixture "$lab"
printf 'g%039d\n' 42 >"$lab/source-commit"
seal_inputs "$lab"
reject bad-source-commit "$lab"

lab=$work/unsafe-input-path
fixture "$lab"
digest=$(hash_file "$lab/source-commit")
printf '%s  ../source-commit\n' "$digest" >"$lab/inputs.sha256"
reject unsafe-input-path "$lab"

lab=$work/changed-pin
fixture "$lab"
replacement_pin=$(pin 8)
rewrite "$lab/fresh/node4.log" 'sub(/pin=[^ ]+/, "pin='"$replacement_pin"'") { print }'
seal_phase "$lab/fresh"
reject changed-pin "$lab"

echo 'disposable Bazel transcript controls passed'
