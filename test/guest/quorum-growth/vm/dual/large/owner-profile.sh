#!/bin/sh
# Transform the private staged owner script; the common lifecycle stays stock.
set -eu
[ "$#" -eq 1 ] || exit 2
[ "$(grep -Fc index.v1.redb "$1")" -eq 2 ] || {
    printf 'dual large stage: unexpected strict-reopen owner index checks\n' >&2
    exit 1
}
for literal in FORGE_PREFILL_SOURCE=1 FORGE_MAX_BYTES=67108864 FORGE_MAX_PARTS=4096 'guest-owner /data/store'; do
    [ "$(grep -Fc "$literal" "$1")" -eq 1 ] || {
        printf 'dual large stage: unexpected owner wiring for %s\n' "$literal" >&2
        exit 1
    }
done
sed -e 's|index\.v1\.redb|index.large.v1.redb|g' \
    -e 's|FORGE_PREFILL_SOURCE=1|FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1|' \
    -e 's|FORGE_MAX_BYTES=67108864|FORGE_MAX_BYTES=167772160|' \
    -e 's|FORGE_MAX_PARTS=4096|FORGE_MAX_PARTS=8192|' \
    -e 's|guest-owner /data/store|guest-owner --large /data/store|' "$1" | awk '
    {print}
    /^[[:space:]]*mkdir \/data\/store$/ {
        print "        if [ \"${DUAL_PHASE:-}\" = disk-loss ]; then . /host/disk-loss.sh; disk_loss_prepare; fi"
        count++
    }
    END {exit count != 1}
'
