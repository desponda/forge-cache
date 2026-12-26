#!/bin/sh
# Transform the private staged owner script; the common lifecycle stays stock.
set -eu
[ "$#" -eq 1 ] || exit 2
[ -f "$(dirname "$0")/owner-rejoin.sh" ] && [ ! -L "$(dirname "$0")/owner-rejoin.sh" ] || {
    printf 'dual large stage: missing owner rejoin helper\n' >&2
    exit 1
}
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
    -e 's|guest-owner /data/store|guest-owner --large /data/store|' "$1" | awk \
    -v helper="$(dirname "$0")/owner-rejoin.sh" '
    BEGIN {
        while ((status = getline line < helper) > 0) helper_lines[++helper_count] = line
        close(helper)
        if (status < 0 || helper_count == 0) helper_error = 1
    }
    $0 == "    boot_id \"$boot\" || fail '\''invalid guest boot ID'\''" {
        print
        print "    owner4_rejoin=0"
        print "    case \"${DUAL_OWNER4_REJOIN-}\" in"
        print "        \"\") ;;"
        print "        1)"
        print "            owner4_rejoin_validate \"${DUAL_PHASE-}\" \"$slot\" \"$phase\" \"$shared/owner4-restart-boot\" \"$receipt\" \"$guard\" \"$boot\" || fail '\''invalid owner 4 rejoin guard or receipt'\''"
        print "            owner4_rejoin=1"
        print "            ;;"
        print "        *) fail '\''invalid owner rejoin selector'\'' ;;"
        print "    esac"
        gate++
        next
    }
    $0 == "    if [ \"$phase\" = fresh ]; then" { check_reopen=1 }
    check_reopen && $0 == "    else" {
        print "    elif [ \"$owner4_rejoin\" != 1 ]; then"
        check_reopen=0
        next
    }
    $0 == "    mkdir \"$guard\" || fail '\''volume already has an active or unresolved run'\''" {
        print "    if [ \"$owner4_rejoin\" != 1 ]; then"
        print "        " $0
        print "    fi"
        guard++
        next
    }
    $0 == "    deadline=$((started + 330))" {
        print
        print "    if [ \"${DUAL_BAZEL_LIVE_REPAIR:-0}\" = 1 ]; then deadline=$((started + 950)); fi"
        budget++
        next
    }
    $0 == "owner_main() {" {
        for (i = 1; i <= helper_count; i++) print helper_lines[i]
        print
        inserted_helper++
        next
    }
    {print}
    /^[[:space:]]*mkdir \/data\/store$/ {
        print "        if [ \"${DUAL_PHASE:-}\" = disk-loss ]; then . /host/disk-loss.sh; disk_loss_prepare; fi"
        count++
    }
    $0 == "    printf '\''%s_READY slot=%s phase=%s boot=%s endpoint=%s\\n'\'' \"$label\" \"$slot\" \"$phase\" \"$boot\" \"$endpoint\"" {
        print "    if [ \"${owner4_rejoin:-0}\" = 1 ]; then"
        print "        owner4_rejoin_report_pin \"$boot\" \"$scratch\" || fail '\''missing strict owner identity'\''"
        print "    fi"
        pin++
    }
    END {exit count != 1 || gate != 1 || guard != 1 || inserted_helper != 1 || pin != 1 || budget != 1 || helper_error}
'
