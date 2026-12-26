#!/bin/sh
# Offline validation of the strict owner4 rejoin guard and generated script.
set -efu
umask 077
here=$(cd "$(dirname "$0")/.." && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-owner-rejoin.XXXXXX")
trap 'rm -rf "$tmp"' EXIT HUP INT TERM
fail() { printf 'owner rejoin test: %s\n' "$*" >&2; exit 1; }

old=aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee
current=11111111-2222-3333-4444-555555555555
root=$tmp/valid
mkdir -p "$root/guard"
printf '%s\n' "$old" >"$root/marker"
printf 'quorum-growth-vm-v1 role=owner slot=4\nstate=running\nboot=%s\n' "$old" >"$root/receipt"
. "$here/large/owner-rejoin.sh"
owner4_rejoin_validate live-repair 4 reopen "$root/marker" "$root/receipt" \
    "$root/guard" "$current" || fail 'valid running receipt and empty guard refused'
[ -d "$root/guard" ] || fail 'validation removed the existing guard'
printf '%s\n' "$old" >"$root/marker.expected"
cmp -s "$root/marker" "$root/marker.expected" || fail 'validation changed the restart marker'

reject() {
    label=$1 phase=$2 slot=$3 owner_phase=$4 marker=$5 receipt=$6 guard=$7 boot=$8
    if owner4_rejoin_validate "$phase" "$slot" "$owner_phase" "$marker" "$receipt" "$guard" "$boot"; then
        fail "accepted $label"
    fi
}

reject wrong-phase fresh 4 reopen "$root/marker" "$root/receipt" "$root/guard" "$current"
reject wrong-slot live-repair 5 reopen "$root/marker" "$root/receipt" "$root/guard" "$current"
reject non-strict-phase live-repair 4 fresh "$root/marker" "$root/receipt" "$root/guard" "$current"
reject same-boot live-repair 4 reopen "$root/marker" "$root/receipt" "$root/guard" "$old"

printf '%s\n' "$old" >"$root/bad-marker"
printf '%s\n\n' "$old" >"$root/bad-marker"
reject extra-marker-line live-repair 4 reopen "$root/bad-marker" "$root/receipt" "$root/guard" "$current"
printf 'AAAAAAAA-bbbb-cccc-dddd-eeeeeeeeeeee\n' >"$root/bad-marker"
reject noncanonical-marker live-repair 4 reopen "$root/bad-marker" "$root/receipt" "$root/guard" "$current"
rm "$root/bad-marker"
ln -s marker "$root/bad-marker"
reject symlink-marker live-repair 4 reopen "$root/bad-marker" "$root/receipt" "$root/guard" "$current"

for state in complete preparing; do
    printf 'quorum-growth-vm-v1 role=owner slot=4\nstate=%s\nboot=%s\n' "$state" "$old" >"$root/bad-receipt"
    reject "$state-receipt" live-repair 4 reopen "$root/marker" "$root/bad-receipt" "$root/guard" "$current"
done
printf 'quorum-growth-vm-v1 role=owner slot=3\nstate=running\nboot=%s\n' "$old" >"$root/bad-receipt"
reject wrong-owner-receipt live-repair 4 reopen "$root/marker" "$root/bad-receipt" "$root/guard" "$current"
printf 'quorum-growth-vm-v1 role=owner slot=4\nstate=running\nboot=%s\nextra\n' "$old" >"$root/bad-receipt"
reject extra-receipt-line live-repair 4 reopen "$root/marker" "$root/bad-receipt" "$root/guard" "$current"
printf 'quorum-growth-vm-v1 role=owner slot=4\nstate=running\nboot=%s\n' "$current" >"$root/bad-receipt"
reject receipt-marker-mismatch live-repair 4 reopen "$root/marker" "$root/bad-receipt" "$root/guard" "$current"
rm "$root/bad-receipt"
ln -s receipt "$root/bad-receipt"
reject symlink-receipt live-repair 4 reopen "$root/marker" "$root/bad-receipt" "$root/guard" "$current"

mkdir "$root/nonempty"
: >"$root/nonempty/active"
reject nonempty-guard live-repair 4 reopen "$root/marker" "$root/receipt" "$root/nonempty" "$current"
reject missing-guard live-repair 4 reopen "$root/marker" "$root/receipt" "$root/missing" "$current"
mv "$root/guard" "$root/guard-dir"
ln -s guard-dir "$root/guard-link"
reject symlink-guard live-repair 4 reopen "$root/marker" "$root/receipt" "$root/guard-link" "$current"

generated=$tmp/owner.large
sh "$here/large/owner-profile.sh" "$here/../owner.sh" >"$generated" || fail 'profile transform refused stock owner'
sh -n "$generated" || fail 'transformed owner is not valid shell'
grep -Fq 'owner4_rejoin_validate "${DUAL_PHASE-}" "$slot" "$phase" "$shared/owner4-restart-boot"' "$generated" ||
    fail 'transformed owner omitted strict rejoin validation'
grep -Fq 'owner4_rejoin_report_pin "$boot" "$scratch"' "$generated" ||
    fail 'transformed owner omitted post-readiness live pin proof'
grep -Fq 'if [ "$owner4_rejoin" != 1 ]; then' "$generated" ||
    fail 'transformed owner no longer distinguishes guard takeover'
pin=$(printf '%064d' 1)
identity="GUEST_LARGE_PIN port=19104 pin=$pin"
ready="192.0.2.14:19104"
printf '%s\n' "$identity" "$ready" >"$root/daemon.log"
[ "$(owner4_rejoin_report_pin "$current" "$root")" = "DUAL_OWNER4_REJOIN slot=5 boot=$current pin=$pin" ] ||
    fail 'valid daemon identity was not reported'
for invalid in "" "$identity extra" "${identity%?}" "GUEST_LARGE_PIN port=19105 pin=$pin" \
        "GUEST_LARGE_PIN port=19104 pin=$(printf '%064d' 0)"; do
    printf '%s\n' "$invalid" "$ready" >"$root/daemon.log"
    if owner4_rejoin_report_pin "$current" "$root"; then fail 'accepted invalid daemon identity'; fi
done
printf '%s\n' "$identity" "$identity" "$ready" >"$root/daemon.log"
if owner4_rejoin_report_pin "$current" "$root"; then fail 'accepted duplicate daemon identity'; fi
printf '%s\n' "$ready" "$identity" >"$root/daemon.log"
if owner4_rejoin_report_pin "$current" "$root"; then fail 'accepted late daemon identity'; fi
printf 'strict owner rejoin fixtures passed\n'
