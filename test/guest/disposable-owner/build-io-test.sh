#!/bin/bash
# Exercise capture with pinned synthetic identities. Never open a real device.
set -euo pipefail
umask 077
export LC_ALL=C FORGE_BUILD_IO=1

die() {
    printf '%s\n' "$*" >&2
    exit 1
}

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-build-io-test.XXXXXXXX")
trap 'rm -r -- "$tmp"' EXIT
run=$tmp/full
mkdir -- "$run"

source "$here/build-io.sh"

# Same representation as volumes_check. The mount IDs and inode numbers
# intentionally differ from the pinned block numbers.
disposable_volume_ids=(
    '4096:17 41 252:16 /synthetic/evidence'
    '4097:18 42 252:32 /synthetic/owner1'
    '4098:19 43 252:48 /synthetic/owner2'
    '4099:20 44 252:64 /synthetic/owner3'
    '4100:21 45 252:80 /synthetic/spare'
)
ids=(252:16 252:32 252:48 252:64 252:80)
sample_no=0
failure=
lost=0

fixture() {
    local slot=$1 field
    printf '%d.%02d' "$((100 + sample_no))" "$((20 + slot))"
    for ((field = 0; field < 17; field++)); do
        printf ' %d' "$((1000 * slot + 17 * sample_no + field))"
    done
}

_build_io_read() {
    local id=$1 slot
    printf '%s\n' "$id" >>"$run/probes"
    case $id in
        252:16) slot=0 ;;
        252:32) slot=1 ;;
        252:48)
            # Fail immediately in the fixture where a removed volume could
            # stall a real probe. The call ledger detects even ignored errors.
            ((lost == 0)) || return 1
            slot=2 ;;
        252:64) slot=3 ;;
        252:80) slot=4 ;;
        *) return 1 ;;
    esac
    case $failure in
        missing) return 1 ;;
        empty) return 0 ;;
        short) printf '100.20 1 2\n' ;;
        bad-uptime) printf '100.2%s\n' " ${valid#* }" ;;
        extra) printf '%s 99\n' "$(fixture "$slot")" ;;
        bad-counter) printf '%s nope\n' "${valid% *}" ;;
        padded-counter) printf '%s 01\n' "${valid% *}" ;;
        '') printf '%s\n' "$(fixture "$slot")" ;;
        *) return 1 ;;
    esac
}

phases=(warmup warm-hit published outage-hit during during-hit spare-warm spare-fresh
    spare-during cold-hit cold-during cold-large)
for phase in "${phases[@]}"; do
    if [[ $phase == published ]]; then lost=1; fi
    for boundary in before after; do
        build_io_sample "$phase" "$boundary"
        for slot in 0 1 2 3 4; do
            if ((lost && slot == 2)); then continue; fi
            printf '%s\n' "${ids[slot]}" >>"$tmp/expected-probes"
            printf '%s %s %d %s %s\n' "$phase" "$boundary" "$slot" "${ids[slot]}" \
                "$(fixture "$slot")" >>"$tmp/expected-rows"
        done
        sample_no=$((sample_no + 1))
    done
done
# Two phases with five devices and ten with four, each sampled twice.
[[ $(wc -l <"$run/build-io.tsv") -eq 100 ]] || die 'expected 100 evidence rows'
cmp "$tmp/expected-rows" "$run/build-io.tsv"
cmp "$tmp/expected-probes" "$run/probes"

for failure in missing empty short bad-uptime extra bad-counter padded-counter; do
    run=$tmp/$failure
    mkdir -- "$run"
    sample_no=0
    lost=0
    valid=$(fixture 0)
    if (build_io_sample warmup before) >"$run/stdout" 2>"$run/stderr"; then
        die "accepted $failure device sample"
    fi
    [[ ! -s $run/build-io.tsv ]] || die "wrote a row for $failure device sample"
    [[ $(cat -- "$run/probes") == 252:16 ]] || die "unexpected probes for $failure"
done

printf 'disposable owner build I/O capture fixtures passed\n'
