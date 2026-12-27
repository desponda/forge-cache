#!/bin/bash
set -euo pipefail
umask 077
extra_phase=
bazel_live_repair=
case "${1:-}" in
    --bazel-live-repair) extra_phase=live-repair; bazel_live_repair=1; shift ;;
    --disk-loss) extra_phase=disk-loss; shift ;;
    --live-loss) extra_phase=live-loss; shift ;;
    --live-repair) extra_phase=live-repair; shift ;;
esac
[ "$#" = 1 ] || { echo 'usage: verify.sh [--disk-loss|--live-loss|--live-repair|--bazel-live-repair] STAGED_TRIAL' >&2; exit 2; }
root=$(cd -- "$1" && pwd -P)
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
if [ -n "$bazel_live_repair" ]; then
    bash "$here/large/bazel-live-repair-stage.sh" check "$root"
else
    bash "$here/large/bazel-live-repair-stage.sh" absent "$root"
    (cd "$root" && shasum -a 256 -c inputs.sha256 --quiet && shasum -a 256 -c phase-inputs.sha256 --quiet)
fi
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
    if [ "$extra_phase" = live-repair ]; then
        [ -f "$root/live-repair-inputs.sha256" ] && [ ! -L "$root/live-repair-inputs.sha256" ] || exit 2
        for input in live-repair-plan live-repair.sh repair-relay.sh; do
            for entry in "inputs/$input" "live-repair/bin/$input"; do
                [ -f "$root/$entry" ] && [ -s "$root/$entry" ] && [ ! -L "$root/$entry" ] || exit 2
            done
            cmp -s "$root/inputs/$input" "$root/live-repair/bin/$input" || exit 2
            awk -v entry="inputs/$input" '$2 == entry {n++} END {exit n != 1}' "$root/inputs.sha256"
            awk -v entry="live-repair/bin/$input" '$2 == entry {n++} END {exit n != 1}' "$root/live-repair-inputs.sha256"
        done
        printf 'shared-large-live-repair-v1 owner=4\n' | cmp -s - "$root/inputs/live-repair-plan" || exit 2
        [ -f "$root/live-repair/bin/settings" ] && [ ! -L "$root/live-repair/bin/settings" ] &&
            printf 'live-repair\n' | cmp -s - "$root/live-repair/bin/settings" || exit 2
        awk '$2 == "live-repair/bin/settings" {n++} END {exit n != 1}' "$root/live-repair-inputs.sha256"
        [ -f "$root/live-repair/bin/profile" ] && [ ! -L "$root/live-repair/bin/profile" ] &&
            cmp -s "$root/inputs/profile" "$root/live-repair/bin/profile" || exit 2
        if [ -z "$bazel_live_repair" ]; then
            (cd "$root" && shasum -a 256 -c live-repair-inputs.sha256 --quiet)
        fi
        "$root/dual-host" verify-large "$root" >/dev/null
        exec "$root/dual-host" verify-live-repair "$root"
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
