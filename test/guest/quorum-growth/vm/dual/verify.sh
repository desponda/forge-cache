#!/bin/bash
set -euo pipefail
umask 077
[ "$#" = 1 ] || { echo 'usage: verify.sh STAGED_TRIAL' >&2; exit 2; }
root=$(cd -- "$1" && pwd -P)
(cd "$root" && shasum -a 256 -c inputs.sha256 --quiet && shasum -a 256 -c phase-inputs.sha256 --quiet)
if [ -e "$root/inputs/profile" ] || [ -L "$root/inputs/profile" ]; then
    [ -f "$root/inputs/profile" ] && [ ! -L "$root/inputs/profile" ] &&
        printf '%s\n' shared-large-append-v1 | cmp -s - "$root/inputs/profile" || exit 2
    for phase in fresh reopen; do
        [ -f "$root/$phase/bin/profile" ] && [ ! -L "$root/$phase/bin/profile" ] &&
            cmp -s "$root/inputs/profile" "$root/$phase/bin/profile" || exit 2
    done
    exec "$root/dual-host" verify-large "$root"
fi
for phase in fresh reopen; do
    [ ! -e "$root/$phase/bin/profile" ] && [ ! -L "$root/$phase/bin/profile" ] || exit 2
done
tmp=$(mktemp "${TMPDIR:-/tmp}/forge-dual-outage.XXXXXX")
trap 'rm -f -- "$tmp"' EXIT
"$root/dual-host" outage "$root" >"$tmp"
sh "$root/inputs/outage-evidence.sh" "$tmp" pooled
"$root/dual-host" verify "$root"
