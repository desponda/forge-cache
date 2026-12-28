#!/usr/bin/env bash
# Portable evidence controls, no Bazel, Linux service or device needed.
set -euo pipefail
export LC_ALL=C
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/rolling-pressure.sh"
dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
bad() { if "$@" >"$dir/bad.out" 2>"$dir/bad.err"; then echo "unexpected acceptance: $*" >&2; exit 1; fi; }

printf '00100\n' >"$dir/go"
printf 'read\t00101\t00120\t0\n' >"$dir/read"
printf 'edit\t00105\t00118\t0\n' >"$dir/edit"
[[ $(pressure_overlap "$dir/go" "$dir/read" "$dir/edit") ==     'overlap_ms=130 read_launch_ms=10 edit_launch_ms=50 read_build_ms=190 edit_build_ms=130' ]]
for invalid in \
    $'edit\t00120\t00130\t0' \
    $'edit\t00099\t00130\t0' \
    $'edit\t00105\t00130\t39' \
    $'edit\t00105\t100000\t0' \
    $'read\t00105\t00130\t0'; do
    printf '%s\n' "$invalid" >"$dir/edit"
    bad pressure_overlap "$dir/go" "$dir/read" "$dir/edit"
done

hash=$(printf '%064d' 1)
cat >"$dir/hit" <<JSON
{"mnemonic":"Genrule","digest":{"hash":"$hash","sizeBytes":"99","hashFunctionName":"SHA256"},"listedOutputs":["bazel-out/k8-fastbuild/bin/hot.bin"],"runner":"remote cache hit","cacheHit":true}
JSON
[[ $(pressure_rows "$dir/hit") ==     "$(printf 'hot\t%s\t99\thit\tbazel-out/k8-fastbuild/bin/hot.bin' "$hash")" ]]
sed 's/"remote cache hit","cacheHit":true/"local"/' "$dir/hit" >"$dir/local"
pressure_rows "$dir/local" | grep -q $'\tlocal\t'
for transform in 's/"cacheHit":true/"cacheHit":false/' 's/"remote cache hit"/"remote"/' \
    's@bazel-out/k8-fastbuild/bin/hot.bin@../hot.bin@' 's/"99"/"0"/' \
    's/"hash":/"hash":"0","hash":/' 's/SHA256/SHA1/'; do
    sed "$transform" "$dir/hit" >"$dir/invalid"
    bad pressure_rows "$dir/invalid"
done
(cat "$dir/hit"; printf 'null\n') >"$dir/invalid"
bad pressure_rows "$dir/invalid"

before='10 0 20 0 30 0 40 0 0 0 0 0 0 0 0 0 3'
after='12 0 24 0 35 0 48 0 0 0 0 0 0 0 0 0 4'
[[ $(pressure_device_counts "$before" "$after") ==     $'verified_builds=2 reads=2 writes=5 read_bytes=2048 write_bytes=4096\nflushes=1' ]]
bad pressure_device_counts "$before" '12 0 999999999999999999 0 35 0 48 0 0 0 0'
printf 'PASS rolling pressure transcript controls\n'
{
    printf '{"placement":{"head_sha256":"%s","phase":"active","generation":0},' "$hash"
    printf '"read_owners":{"schema":"forge-disposable-capacity-v1","complete":true,"copies":1,"observed_owners":4,"owners":['
    for slot in 0 1 2 3; do
        if ((slot)); then printf ','; fi
        usage=0 objects=0
        case "$slot" in
            0) usage=4096; objects=1 ;;
            1) usage=4244; objects=2 ;; # Archived hot artifact + Bazel Action.
            2) usage=225; objects=1 ;; # A small Command can use another shard.
        esac
        printf '{"slot":%d,"status":"ok","capacity":{"segment_writable":true,' "$slot"
        printf '"bytes":{"limit":"8191","used":"%d"},"objects":{"limit":"16","used":"%d"},' "$usage" "$objects"
        printf '"parts":{"limit":"16","used":"%d"},"reserved_tail_bytes":"0","indexed_chunk_bytes":"%d","committed_end_bytes":"%d"}}' \
            "$objects" "$usage" "$usage"
    done
    printf '],"totals":{"indexed_chunk_bytes":"8565"}}}\n'
} >"$dir/capacity"
capacity_test() { awk -v head="$hash" -v mode=capacity -f "$here/pressure-evidence.awk" "$1"; }
[[ $(capacity_test "$dir/capacity") == $'8565\t8565' ]]
# The v3 object count and byte limits could not hold the archived pair.
sed 's/"limit":"8191"/"limit":"4096"/g; s/"limit":"16","used":"2"/"limit":"1","used":"2"/' \
    "$dir/capacity" >"$dir/invalid"
bad capacity_test "$dir/invalid"
for transform in 's/"generation":0/"generation":1/' 's/"slot":0,//' 's/"observed_owners":4/"observed_owners":3/' \
    's/"indexed_chunk_bytes":"8565"/"indexed_chunk_bytes":"8566"/' 's/"segment_writable":true/"segment_writable":false/' \
    's/"used":"4244"/"used":"8192"/' 's/"used":"4244"/"used":"4095"/' \
    's/"reserved_tail_bytes":"0"/"reserved_tail_bytes":"1"/'; do
    sed "$transform" "$dir/capacity" >"$dir/invalid"
    bad capacity_test "$dir/invalid"
done
printf 'PASS rolling pressure capacity controls\n'

base_cas=(2 3 4 5)
layout=/fixture/layout
cas_members=cas-pins
started=
start_cas() {
    [[ ${reject_slot:-} != "$1" ]] || return 1
    started=$started$1
}
member() { printf 'member-%s\n' "$1"; }
operator() {
    [[ $started == 2345 && $# == 5 && $1 == layout && $2 == disposable-turnover-layout &&
        $3 == "$layout" && $4 == "$cas_members" && $5 == member-6,member-7 ]] || return 1
    : >"$dir/layout.called"
}
reject_slot=4
bad pressure_start_layout
[[ ! -e $dir/layout.called ]]
unset reject_slot
started=
pressure_start_layout
[[ -f $dir/layout.called ]]

run=$dir cost_device=vdb wave=payload-wave
mkdir "$run/$wave"
printf '%s\n%s\n' "$before" "$after" >"$run/$wave/device.bounds"
pressure_capacity() { return "${capacity_status:-0}"; }
capacity_status=1
bad pressure_finish_wave "$wave" c
[[ ! -e $run/$wave/device.cost && -s $run/$wave/device.bounds ]]
capacity_status=0
pressure_finish_wave "$wave" c
grep -q '^verified_builds=2 reads=2 writes=5 ' "$run/$wave/device.cost"
printf 'PASS typed setup order and qualified cost controls\n'

# Real 4 KiB payload bytes can sit next to binary housekeeping bytes.
source "$here/fixture.sh"
(
    cd "$dir"
    printf '%-4096s' 'forge pressure segment witness' >hot.txt
    value=$(sha256sum <hot.txt)
    digest=${value%% *}
    printf '\001\002action' >payload.v1.seg
    cat hot.txt >>payload.v1.seg
    printf '\000command' >>payload.v1.seg
    pressure_segment hot "$digest" payload.v1.seg
    printf '%-4096s' 'wrong same-size output' >payload.v1.seg
    bad pressure_segment hot "$digest" payload.v1.seg
    cat hot.txt hot.txt >payload.v1.seg
    bad pressure_segment hot "$digest" payload.v1.seg
)
printf 'PASS physical witness with Bazel bookkeeping controls\n'
