#!/bin/bash
set -euo pipefail
umask 077
extra_phase=
case "${1:-}" in
    --disk-loss) extra_phase=disk-loss; shift ;;
    --live-loss) extra_phase=live-loss; shift ;;
esac
[ "$#" = 1 ] || { echo 'usage: verify.sh [--disk-loss|--live-loss] STAGED_TRIAL' >&2; exit 2; }
root=$(cd -- "$1" && pwd -P)
(cd "$root" && shasum -a 256 -c inputs.sha256 --quiet && shasum -a 256 -c phase-inputs.sha256 --quiet)
if [ -e "$root/inputs/profile" ] || [ -L "$root/inputs/profile" ]; then
    [ -f "$root/inputs/profile" ] && [ ! -L "$root/inputs/profile" ] &&
        printf '%s\n' shared-large-append-v1 | cmp -s - "$root/inputs/profile" || exit 2
    for phase in fresh reopen; do
        [ -f "$root/$phase/bin/profile" ] && [ ! -L "$root/$phase/bin/profile" ] &&
            cmp -s "$root/inputs/profile" "$root/$phase/bin/profile" || exit 2
    done
    if [ "$extra_phase" = live-loss ]; then
        for marker in inputs/live-loss-plan live-loss/bin/live-loss-plan live-loss-inputs.sha256; do
            [ -f "$root/$marker" ] && [ ! -L "$root/$marker" ] || exit 2
        done
        for marker in inputs/live-loss-plan live-loss/bin/live-loss-plan; do
            printf 'shared-large-live-loss-v1 owner=4\n' | cmp -s - "$root/$marker" || exit 2
        done
        (cd "$root" && shasum -a 256 -c live-loss-inputs.sha256 --quiet)
        exec "$root/dual-host" verify-live-loss "$root"
    fi
    if [ "$extra_phase" = disk-loss ]; then
        (cd "$root" && shasum -a 256 -c disk-loss-inputs.sha256 --quiet)
        exec "$root/dual-host" verify-disk-loss "$root"
    fi
    exec "$root/dual-host" verify-large "$root"
fi
[ -z "$extra_phase" ] || exit 2
for phase in fresh reopen; do
    [ ! -e "$root/$phase/bin/profile" ] && [ ! -L "$root/$phase/bin/profile" ] || exit 2
done
tmp=$(mktemp "${TMPDIR:-/tmp}/forge-dual-outage.XXXXXX")
trap 'rm -f -- "$tmp"' EXIT
"$root/dual-host" outage "$root" >"$tmp"
sh "$root/inputs/outage-evidence.sh" "$tmp" pooled
"$root/dual-host" verify "$root"
