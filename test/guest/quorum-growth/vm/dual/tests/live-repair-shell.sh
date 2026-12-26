#!/bin/bash
# Exercise staging, launch dispatch and verifier gates with a shell host stub.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-live-repair-shell.XXXXXX")
trap 'rm -r -- "$tmp"' EXIT
tmp=$(cd -- "$tmp" && pwd -P)

# Guest components are implemented separately. Stage stand-ins in a
# temporary copy of the real shell orchestrator and its existing inputs.
growth=$tmp/growth
vm=$growth/vm
dual=$vm/dual
mkdir -p "$dual"/{guest,large} "$tmp"/{bin,stock,tools,boot,etcd,images}
cp "$here"/{stage,verify}.sh "$dual/"
cp "$here"/guest/*.sh "$dual/guest/"
cp "$here"/large/{owner-profile,owner-rejoin,control-large,spool,bazel-live-repair-stage}.sh "$dual/large/"
cp "$here"/../{owner,voter,outage,outage-control}.sh "$vm/"
cp "$here"/../../{debt,outage-evidence,run}.sh "$growth/"
for helper in live-repair repair-relay; do
    printf '#!/bin/sh\n# %s fixture\n' "$helper" >"$dual/large/$helper.sh"
done
# The only replacement in the launcher is its absolute timeout program.
# The stub rejects every command other than the fixture's dual-host.
grep -Fq ' /usr/bin/timeout ' "$here/run.sh"
sed 's| /usr/bin/timeout | timeout |' "$here/run.sh" >"$dual/run.sh"

cat >"$tmp/bin/file" <<'STUB'
#!/bin/sh
printf '%s\n' 'ELF 64-bit LSB executable, ARM aarch64, statically linked'
STUB
cat >"$tmp/bin/codesign" <<'STUB'
#!/bin/sh
test "$1:$2" = --verify:--strict
STUB
cat >"$tmp/bin/df" <<'STUB'
#!/bin/sh
printf '%s\n' 'Filesystem 1024-blocks Used Available Capacity Mounted on' '/dev/fixture 5000000 0 5000000 0% /'
STUB
cat >"$tmp/bin/timeout" <<'STUB'
#!/bin/sh
set -eu
[ "$1:$2:$4" = "-k:5:$FIXTURE_ROOT/dual-host" ] || exit 2
export FIXTURE_LIMIT=$3
shift 3
exec "$@"
STUB
cat >"$tmp/tools/dual-host" <<'STUB'
#!/bin/sh
set -eu
case "$1" in
    clone)
        printf 'clone %s\n' "${2%/disk.img}" >>"$FIXTURE_TRACE"
        printf 'disposable clone\n' >"$3"
        ;;
    launch-large)
        [ "$2" = "$FIXTURE_ROOT" ]
        printf 'launch %s %s\n' "$3" "$FIXTURE_LIMIT" >>"$FIXTURE_TRACE"
        if [ "$3" = live-repair ]; then
            [ -f "$2/fresh/ok" ] && [ -f "$2/reopen/ok" ] && [ "$FIXTURE_LIMIT" = 240 ]
        else
            [ "$FIXTURE_LIMIT" = 325 ]
        fi
        : >"$2/$3/ok"
        ;;
    verify-large)
        [ "$2" = "$FIXTURE_ROOT" ]
        printf 'verify-large\n' >>"$FIXTURE_TRACE"
        [ -f "$2/fresh/ok" ] && [ -f "$2/reopen/ok" ]
        ;;
    verify-live-repair)
        [ "$2" = "$FIXTURE_ROOT" ]
        printf 'verify-live-repair\n' >>"$FIXTURE_TRACE"
        [ -f "$2/live-repair/ok" ]
        ;;
    *) printf 'unexpected fixture operation %s\n' "$1" >&2; exit 2 ;;
esac
STUB
chmod +x "$tmp/bin/"* "$tmp/tools/dual-host" "$dual/run.sh" "$dual/verify.sh"
export PATH="$tmp/bin:$PATH" FIXTURE_TRACE="$tmp/trace" FIXTURE_ROOT="$tmp/trial"
for file in stock/forge-service stock/quorum-growth-probe tools/dual-client tools/dual-relay \
    etcd/etcd etcd/etcdctl boot/Image boot/initrd; do
    printf 'fixture\n' >"$tmp/$file"
done
printf '%040d\n' 5 >"$tmp/stock/source-commit"
(cd "$tmp/stock" && shasum -a 256 -- forge-service quorum-growth-probe >SHA256SUMS)
for slot in {1..12}; do
    image="$tmp/images/node$slot/disk.img"
    mkdir -p "${image%/*}"
    dd if=/dev/zero of="$image" bs=1 seek=805306367 count=1 2>/dev/null
    printf '\123\357' | dd of="$image" bs=1 seek=1080 conv=notrunc 2>/dev/null
    printf '%016d' "$slot" | dd of="$image" bs=1 seek=1128 conv=notrunc 2>/dev/null
done
: >"$tmp/lock"
bash "$dual/stage.sh" --large-live-repair "$FIXTURE_ROOT" "$tmp/stock" "$tmp/boot" \
    "$tmp/etcd" "$tmp/images" "$tmp/tools" >/dev/null
[[ $(grep -c '^clone ' "$FIXTURE_TRACE") == 12 && ! -e "$FIXTURE_ROOT/live-repair/images" ]]
cmp "$FIXTURE_ROOT/inputs/live-repair-plan" "$FIXTURE_ROOT/live-repair/bin/live-repair-plan"
for helper in live-repair.sh repair-relay.sh; do
    cmp "$FIXTURE_ROOT/inputs/$helper" "$FIXTURE_ROOT/live-repair/bin/$helper"
    [[ ! -e "$FIXTURE_ROOT/fresh/bin/$helper" && ! -e "$FIXTURE_ROOT/reopen/bin/$helper" ]]
done
: >"$FIXTURE_TRACE"

# Even a valid checksum list cannot authorize a stale selector or omit
# the repair scripts from that list.
plan="$FIXTURE_ROOT/inputs/live-repair-plan"
cp "$plan" "$tmp/plan"
chmod u+w "$plan"
printf 'shared-large-live-repair-v1 owner=5\n' >"$plan"
(
    cd "$FIXTURE_ROOT"
    shasum -a 256 -- Image initrd dual-host source-commit inputs/* >inputs.sha256
    shasum -a 256 -- live-repair/bin/* >live-repair-inputs.sha256
)
if "$dual/run.sh" --live-repair "$FIXTURE_ROOT" "$tmp/lock" >/dev/null 2>&1; then exit 1; fi
if bash "$dual/verify.sh" --live-repair "$FIXTURE_ROOT" >/dev/null 2>&1; then exit 1; fi
cat "$tmp/plan" >"$plan"
chmod 0444 "$plan"
(
    cd "$FIXTURE_ROOT"
    shasum -a 256 -- Image initrd dual-host source-commit inputs/* >inputs.sha256
    shasum -a 256 -- live-repair/bin/* >"$tmp/live-repair.sha256"
    awk '$2 != "live-repair/bin/repair-relay.sh"' "$tmp/live-repair.sha256" >live-repair-inputs.sha256
)
if "$dual/run.sh" --live-repair "$FIXTURE_ROOT" "$tmp/lock" >/dev/null 2>&1; then exit 1; fi
if bash "$dual/verify.sh" --live-repair "$FIXTURE_ROOT" >/dev/null 2>&1; then exit 1; fi
cp "$tmp/live-repair.sha256" "$FIXTURE_ROOT/live-repair-inputs.sha256"
if "$dual/run.sh" --live-loss "$FIXTURE_ROOT" "$tmp/lock" >/dev/null 2>&1; then exit 1; fi
[[ ! -s "$FIXTURE_TRACE" ]]

# Direct verification of a third phase still requires the original pair.
if bash "$dual/verify.sh" --live-repair "$FIXTURE_ROOT" >/dev/null 2>&1; then exit 1; fi
[[ $(cat "$FIXTURE_TRACE") == verify-large ]]
: >"$FIXTURE_TRACE"
"$dual/run.sh" --live-repair "$FIXTURE_ROOT" "$tmp/lock"
cat >"$tmp/want" <<'ROWS'
launch fresh 325
launch reopen 325
verify-large
launch live-repair 240
verify-large
verify-live-repair
ROWS
cmp "$tmp/want" "$FIXTURE_TRACE"
printf 'live-repair shell orchestration fixtures passed\n'
