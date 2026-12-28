#!/usr/bin/env bash
# Run only on a fresh, otherwise idle ARM64 Linux worker as an unprivileged user.
set -euo pipefail
umask 077
export LC_ALL=C CARGO_INCREMENTAL=0
fail() { printf '%s\n' "$*" >&2; exit 1; }
[[ $# == 0 && $(uname -sm) == 'Linux aarch64' && $EUID != 0 ]] ||
    fail 'Requires unprivileged ARM64 Linux and no arguments.'
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
[[ -z $(git status --porcelain --untracked-files=all) ]] || fail 'Checkout is dirty.'
base=d9738b79ac13d65126d611ea3f59b0245e004814
candidate=5d7f3c602b96cc025d066e4da63edea5807a7770
groups=native/service/src/frontend/cluster/disposable/cas/groups.rs
[[ $(git show -s --format=%P HEAD) == "$candidate" &&
   $(git show -s --format=%P "$candidate") == "$base" ]] || fail 'Unexpected comparison ancestry.'
[[ $(git diff --name-only "$base" "$candidate" -- native |
    sed '\|^native/service/src/frontend/cluster/disposable/cas/groups_pair\.rs$|d') == "$groups" ]] || fail 'Unexpected native source delta.'
fixture=test/disposable-cache/hot-reads.sh
git diff --quiet "$base" HEAD -- "$fixture" native/service/examples/router-hot{.rs,/} ||
    fail 'Unexpected workload change.'

rustup run stable rustc -Vv
rustup run stable cargo -V
time_bin=/usr/bin/time
if [[ ! -x $time_bin && ${GITHUB_ACTIONS:-} == true ]]; then
    time_bin="${RUNNER_TEMP:?}/warm-dispatch-tools/usr/bin/time"
fi
[[ -x $time_bin ]] || fail 'GNU time is required.'
"$time_bin" --version | sed -n '1p'
uname -smr
printf 'Online CPUs: %s\n' "$(getconf _NPROCESSORS_ONLN)"
grep -E '^Cpus_allowed_list:|^Mems_allowed_list:' /proc/self/status
grep '^MemTotal:' /proc/meminfo
printf 'Base %s\nCandidate %s\n' "$base" "$candidate"

scratch=$(mktemp -d /tmp/forge-warm-dispatch.XXXXXXXX)
active=
launching=0
interrupted=0
keep_scratch=0
run=
build_log=
cleanup() {
    local status=$? supervisor_status=0
    trap - EXIT
    trap '' INT TERM HUP
    if [[ -n $active ]]; then
        kill -TERM "$active" 2>/dev/null || :
        wait "$active" || supervisor_status=$?
        if ((supervisor_status == 75)); then keep_scratch=1; fi
    fi
    if ((status != 0)); then
        if [[ -n $build_log && -f ${build_log%.err}.json ]]; then
            { jq -r 'select(.reason == "compiler-message" and .message.level == "error") |
                .message.rendered // .message.message' "${build_log%.err}.json" 2>/dev/null ||
                :; } | tail -c 2048 | sed "s|$scratch|[scratch]|g" >&2
        fi
        local log
        for log in "$build_log" "$run"/wrapper.log "$run"/forge-hot-reads.*/client.err; do
            [[ -n $log && $log == "$scratch/"* && -f $log ]] || continue
            printf 'Failure excerpt (%s)\n' "${log##*/}" >&2
            tail -c 2048 -- "$log" | sed "s|$scratch|[scratch]|g" >&2
            printf '\n' >&2
        done
    fi
    if ((keep_scratch)); then
        printf '%s\n' 'Scratch retained because process reaping could not be confirmed.' >&2
    else
        rm -rf -- "$scratch"
    fi
    exit "$status"
}
trap cleanup EXIT
interrupt() {
    if ((interrupted == 0)); then interrupted=$1; fi
    if ((launching == 0)); then exit "$interrupted"; fi
}
trap 'interrupt 130' INT
trap 'interrupt 143' TERM
trap 'interrupt 129' HUP
export CARGO_HOME="$scratch/cargo" CARGO_TARGET_DIR="$scratch/target" TMPDIR="$scratch/tmp"
mkdir -- "$TMPDIR" "$scratch/src"
supervisor=$PWD/scripts/benchmark-warm-dispatch.py
bounded() {
    local rc=0
    launching=1
    python3 -I -B "$supervisor" run "$scratch" "${run:-$scratch}" "$@" &
    active=$!
    launching=0
    if ((interrupted)); then exit "$interrupted"; fi
    wait "$active" || rc=$?
    active=
    if ((rc == 75)); then keep_scratch=1; fi
    ((rc == 0)) || fail "Bounded stage failed (status $rc)."
}

cgroup_sample() {
    local label=$1 path key
    path=$(sed -n 's/^0:://p' /proc/self/cgroup)
    [[ -n $path ]] || return 0
    for key in cpu.max cpu.stat memory.max memory.events; do
        [[ -r /sys/fs/cgroup$path/$key ]] || continue
        sed "s/^/$label $key /" "/sys/fs/cgroup$path/$key"
    done
}

repo=$PWD
# Place each revision at the same private source path. Reuse only the job-local
# target and ask Cargo to build again after replacing the changed source.
git archive "$base" | tar -x -C "$scratch/src"
cd "$scratch/src"
manifest=native/service/Cargo.toml
cargo=(rustup run stable cargo)
build=(build --release --locked --offline --jobs 4 --manifest-path "$manifest")
bounded 180 "${cargo[@]}" fetch --locked --manifest-path "$manifest"
bounded 30 "${cargo[@]}" metadata --offline --locked --format-version 1 --manifest-path "$manifest" > /dev/null
bounded 420 "${cargo[@]}" "${build[@]}" --example router-hot
cp -- "$CARGO_TARGET_DIR/release/examples/router-hot" "$scratch/router-hot"

for arm in base candidate; do
    if [[ $arm == candidate ]]; then
        # The allowlist establishes that this is the only compiled source delta.
        git -C "$repo" show "$candidate:$groups" > "$scratch/src/$groups"
    fi
    bounded 30 "${cargo[@]}" clean --release --locked --offline --manifest-path "$manifest" -p forge-service
    build_log=$scratch/$arm-build.err
    bounded 420 "${cargo[@]}" "${build[@]}" --bin forge-service --message-format=json-render-diagnostics \
        > "$scratch/$arm-build.json" 2>"$build_log"
    jq -cs '
      [ .[] | select(.reason == "compiler-artifact") |
        {package_id, features, name: .target.name, kind: .target.kind, profile} ] |
      sort_by(.package_id, .name, .kind)
    ' "$scratch/$arm-build.json" > "$scratch/$arm-features.json"
    jq -e 'any(.[]; .name == "forge-service" and .kind == ["bin"])' \
        "$scratch/$arm-features.json" > /dev/null
    cp -- "$CARGO_TARGET_DIR/release/forge-service" "$scratch/$arm-service"
done
cd "$repo"
build_log=
cmp -s "$scratch/base-features.json" "$scratch/candidate-features.json" ||
    fail 'The two bin-only builds reported different effective feature graphs.'
printf 'Identical Cargo feature receipt SHA-256 %s\n' "$(sha256sum "$scratch/base-features.json" | cut -d ' ' -f 1)"
# Print a normalized receipt without package IDs containing checkout paths.
jq -c 'map({name, kind, features, profile})' "$scratch/base-features.json"
cmp -s "$scratch/base-service" "$scratch/candidate-service" && fail 'Service binaries are identical.'
(cd "$scratch"; sha256sum base-service candidate-service router-hot)
sha256sum "$fixture" | cut -d ' ' -f 1 | sed 's/^/Fixture SHA-256 /'

trial=0
for arm in base candidate candidate base; do
    trial=$((trial + 1))
    run=$(mktemp -d "$scratch/run.XXXXXXXX")
    # GNU time covers the entire serial fixture. Max RSS is a process high
    # water mark from wait accounting, not total concurrent fixture RSS.
    printf 'Trial arm %s\n' "$arm"
    cgroup_sample "before-$trial"
    bounded 310 "$time_bin" -f 'fixture_user_s=%U fixture_system_s=%S fixture_maxrss_kib=%M' \
        -o "$run/resources" bash "$repo/$fixture" "$scratch/$arm-service" \
        "$scratch/router-hot" "$run" rolling > "$run/wrapper.log" 2>&1
    cgroup_sample "after-$trial"
    shopt -s nullglob
    cells=("$run"/forge-hot-reads.*/cells.jsonl)
    (("${#cells[@]}" == 1)) || fail 'Expected one fixture evidence file.'
    python3 -I -B "$supervisor" evidence "${cells[0]}" "$scratch/header.json"
    cat "$run/resources"
    jq -c --arg arm "$arm" --argjson trial "$trial" '. + {revision_arm:$arm, trial:$trial}' "${cells[0]}"
done
printf '{"workload":"forge-router-hot-v1","status":"comparison_complete","order":["base","candidate","candidate","base"],"trials":4,"cells":96}\n'
