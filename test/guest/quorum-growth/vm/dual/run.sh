#!/bin/zsh
# Explicit operator action. Staging and verification never enter this path.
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
here=${0:A:h}
[[ $# == 2 && -d "$1" && ! -L "$1" && -f "$2" && ! -L "$2" ]] || {
    print -u2 -- "usage: $0 [--disk-loss|--live-loss|--live-repair|--bazel-live-repair] STAGED_TRIAL SHARED_WORKER_LOCK"
    exit 2
}
root=${1:A}
zmodload zsh/system
zsystem flock -t 720 -f worker "${2:A}"
set -o noclobber
check() {
    if [[ -n "$bazel_live_repair" ]]; then
        bash "$here/large/bazel-live-repair-stage.sh" check "$root"
    else
        (cd "$root" && shasum -a 256 -c inputs.sha256 --quiet && shasum -a 256 -c phase-inputs.sha256 --quiet)
    fi
}
if [[ -z "$bazel_live_repair" ]]; then
    bash "$here/large/bazel-live-repair-stage.sh" absent "$root"
fi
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
check_extra() {
    [[ "$launch_verb" == launch-large && -f "$root/$extra_phase-inputs.sha256" &&
        ! -L "$root/$extra_phase-inputs.sha256" ]] || exit 2
    if [[ "$extra_phase" == live-loss ]]; then
        for marker in inputs/live-loss-plan live-loss/bin/live-loss-plan; do
            [[ -f "$root/$marker" && ! -L "$root/$marker" ]] &&
                printf 'shared-large-live-loss-v1 owner=4\n' | cmp -s - "$root/$marker" || exit 2
        done
    elif [[ "$extra_phase" == live-repair ]]; then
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
    fi
    if [[ -z "$bazel_live_repair" ]]; then
        (cd "$root" && shasum -a 256 -c "$extra_phase-inputs.sha256" --quiet)
    fi
}
phases=(fresh reopen)
if [[ -n "$extra_phase" ]]; then
    check_extra
    phases+=("$extra_phase")
fi
for phase in "${phases[@]}"; do
    if [[ "$phase" == "$extra_phase" ]]; then
        if [[ -n "$bazel_live_repair" ]]; then
            # The two standard boots precede the pilot. Their profiles and
            # manifests were checked on entry to each phase.
            check
            "$root/dual-host" verify-large "$root"
        else
            "$here/verify.sh" "$root"
        fi
        check_extra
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
    phase_limit=325
    if [[ "$phase" == live-repair ]]; then
        phase_limit=240
        if [[ -n "$bazel_live_repair" ]]; then phase_limit=980; fi
    fi
    if /usr/bin/timeout -k 5 "$phase_limit" "$root/dual-host" "$launch_verb" "$root" "$phase" >"$dir/host.running" 2>"$dir/host.err"; then
        mv -n -- "$dir/host.running" "$dir/host.log"
        [[ ! -e "$dir/host.running" ]] || exit 1
    else
        result=$?
        print -u2 -- "$phase failed ($result); logs retained in $dir"
        exit "$result"
    fi
done
if [[ -n "$bazel_live_repair" ]]; then
    "$here/verify.sh" --bazel-live-repair "$root"
elif [[ -n "$extra_phase" ]]; then
    "$here/verify.sh" "--$extra_phase" "$root"
else
    "$here/verify.sh" "$root"
fi
