#!/bin/zsh
# Explicit operator action. Staging and verification never enter this path.
set -euo pipefail
umask 077
here=${0:A:h}
[[ $# == 2 && -d "$1" && ! -L "$1" && -f "$2" && ! -L "$2" ]] || {
    print -u2 -- "usage: $0 STAGED_TRIAL SHARED_WORKER_LOCK"
    exit 2
}
root=${1:A}
zmodload zsh/system
zsystem flock -t 720 -f worker "${2:A}"
set -o noclobber
check() {
    (cd "$root" && shasum -a 256 -c inputs.sha256 --quiet && shasum -a 256 -c phase-inputs.sha256 --quiet)
}
for phase in fresh reopen; do
    check
    dir="$root/$phase"
    [[ ! -e "$dir/host.log" && ! -L "$dir/host.log" && ! -e "$dir/host.running" && ! -L "$dir/host.running" ]] || exit 2
    if /usr/bin/timeout -k 5 325 "$root/dual-host" launch "$root" "$phase" >"$dir/host.running" 2>"$dir/host.err"; then
        mv -n -- "$dir/host.running" "$dir/host.log"
        [[ ! -e "$dir/host.running" ]] || exit 1
    else
        result=$?
        print -u2 -- "$phase failed ($result); logs retained in $dir"
        exit "$result"
    fi
done
"$here/verify.sh" "$root"
