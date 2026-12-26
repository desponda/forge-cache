#!/bin/bash
set -euo pipefail
umask 077
[ "$#" = 1 ] || { echo 'usage: verify.sh STAGED_TRIAL' >&2; exit 2; }
root=$(cd -- "$1" && pwd -P)
(cd "$root" && shasum -a 256 -c inputs.sha256 --quiet && shasum -a 256 -c phase-inputs.sha256 --quiet)
tmp=$(mktemp "${TMPDIR:-/tmp}/forge-dual-outage.XXXXXX")
trap 'rm -f -- "$tmp"' EXIT
"$root/dual-host" outage "$root" >"$tmp"
sh "$root/inputs/outage-evidence.sh" "$tmp" pooled
"$root/dual-host" verify "$root"
