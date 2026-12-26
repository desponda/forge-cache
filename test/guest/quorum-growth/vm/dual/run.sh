#!/bin/zsh
# Explicit operator action. Staging and verification never enter this path.
set -euo pipefail
umask 077
disk_loss=0
if [[ ${1:-} == --disk-loss ]]; then disk_loss=1; shift; fi
here=${0:A:h}
[[ $# == 2 && -d "$1" && ! -L "$1" && -f "$2" && ! -L "$2" ]] || {
    print -u2 -- "usage: $0 [--disk-loss] STAGED_TRIAL SHARED_WORKER_LOCK"
    exit 2
}
root=${1:A}
zmodload zsh/system
zsystem flock -t 720 -f worker "${2:A}"
set -o noclobber
check() {
    (cd "$root" && shasum -a 256 -c inputs.sha256 --quiet && shasum -a 256 -c phase-inputs.sha256 --quiet)
}
check
launch_verb=launch
if [[ -e "$root/inputs/profile" || -L "$root/inputs/profile" ]]; then
    [[ -f "$root/inputs/profile" && ! -L "$root/inputs/profile" ]] &&
        printf '%s\n' shared-large-append-v1 | cmp -s - "$root/inputs/profile" || exit 2
    launch_verb=launch-large
    available=$(df -Pk "$root" | awk 'NR==2 {print $4}')
    if [[ "$available" != <-> || "$available" -lt 3670016 ]]; then
        print -u2 -- 'reserve 3.5 GiB of physical scratch for shared-large'
        exit 2
    fi
fi
if ((disk_loss)); then
    [[ "$launch_verb" == launch-large && -f "$root/disk-loss-inputs.sha256" &&
        ! -L "$root/disk-loss-inputs.sha256" ]] || exit 2
    (cd "$root" && shasum -a 256 -c disk-loss-inputs.sha256 --quiet)
fi
phases=(fresh reopen)
if ((disk_loss)); then phases+=(disk-loss); fi
for phase in "${phases[@]}"; do
    if [[ "$phase" == disk-loss ]]; then
        "$here/verify.sh" "$root"
        (cd "$root" && shasum -a 256 -c disk-loss-inputs.sha256 --quiet)
    fi
    check
    dir="$root/$phase"
    if [[ "$launch_verb" == launch-large ]]; then
        [[ -f "$dir/bin/profile" && ! -L "$dir/bin/profile" ]] &&
            cmp -s "$root/inputs/profile" "$dir/bin/profile" || exit 2
        available=$(df -Pk "$root" | awk 'NR==2 {print $4}')
        if [[ "$available" != <-> || "$available" -lt 1048576 ]]; then
            print -u2 -- 'reserve 1 GiB of physical scratch before each shared-large boot'
            exit 2
        fi
    elif [[ -e "$dir/bin/profile" || -L "$dir/bin/profile" ]]; then
        exit 2
    fi
    [[ ! -e "$dir/host.log" && ! -L "$dir/host.log" && ! -e "$dir/host.running" && ! -L "$dir/host.running" ]] || exit 2
    if /usr/bin/timeout -k 5 325 "$root/dual-host" "$launch_verb" "$root" "$phase" >"$dir/host.running" 2>"$dir/host.err"; then
        mv -n -- "$dir/host.running" "$dir/host.log"
        [[ ! -e "$dir/host.running" ]] || exit 1
    else
        result=$?
        print -u2 -- "$phase failed ($result); logs retained in $dir"
        exit "$result"
    fi
done
if ((disk_loss)); then
    "$here/verify.sh" --disk-loss "$root"
else
    "$here/verify.sh" "$root"
fi
