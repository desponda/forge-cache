#!/usr/bin/env bash
# Trusted local ext4 trial with standalone Linux Bazel 7.6.1.
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin
unset CDPATH

usage() {
    printf '%s\n' 'Usage: bash large-outputs.sh ABS_FORGE ABS_BAZEL EXISTING_EMPTY_SCRATCH [BASE_PORT]' \
        'Optional device accounting: set FORGE_COST_DISK_STAT=/sys/class/block/vdX/stat' \
        'and FORGE_COST_DISK_DELTAS=/absolute/path/to/disk-deltas. Use a dedicated ext4 disk.'
}
fail() { printf 'disposable large outputs: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 3 && $# != 4 ]]; then usage >&2; exit 2; fi
disk_stat=${FORGE_COST_DISK_STAT-}
disk_deltas=${FORGE_COST_DISK_DELTAS-}
if [[ ${FORGE_COST_DISK_STAT+x} || ${FORGE_COST_DISK_DELTAS+x} ]]; then
    [[ $disk_stat && $disk_deltas ]] || fail 'device accounting requires both settings'
    [[ $disk_stat =~ ^/sys/class/block/vd[a-z]/stat$ && $disk_deltas == /* &&
       -f $disk_deltas && -x $disk_deltas ]] || fail 'expected a virtio stat path and an absolute disk-deltas executable'
fi
((BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4))) ||
    fail 'requires Bash 4.4 or later'
[[ $(uname -s) == Linux && $EUID != 0 ]] || fail 'requires unprivileged Linux'
forge=$1 bazel=$2 scratch=$3 base=${4:-19000}
for tool in "$forge" "$bazel"; do
    [[ $tool == /* && -f $tool && -x $tool ]] || fail "expected an absolute executable: $tool"
done
[[ $(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]') == 7f454c46 ]] &&
    grep -aFq 'A-server.jar' "$bazel" || fail 'expected standalone Linux Bazel'
[[ $scratch == /* && -d $scratch && ! -L $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an existing owned writable absolute directory'
scratch=$(realpath -e -- "$scratch")
contents=$(find "$scratch" -mindepth 1 -maxdepth 1 -print -quit)
[[ $scratch != / && -z $contents && $(findmnt -n -T "$scratch" -o FSTYPE) == ext4 ]] ||
    fail 'scratch must be empty and on ext4'
available=$(df -Pk -- "$scratch" | awk 'END {print $4}')
[[ $available =~ ^[0-9]+$ ]] && ((available >= 2097152)) || fail 'scratch needs 2 GiB free'
[[ $base =~ ^[1-9][0-9]{3,4}$ ]] && ((base >= 1024 && base <= 65530)) ||
    fail 'base port must be in 1024..65530'

# Record aggregate activity on the dedicated guest device containing the
# client, stores, edge scratch and logs. Hold samples in memory until the
# drain ends so the evidence files themselves do not enter the window.
if [[ $disk_stat ]]; then
    disk_path=$(realpath -e -- "${disk_stat%/stat}") || fail 'cannot resolve the measured device'
    disk_id=$(stat -c '%Hd:%Ld' -- "$scratch")
    disk_mount=$(findmnt -n -T "$scratch" -o TARGET) || fail 'cannot resolve the measured mount'
    [[ $(realpath -e -- "/sys/dev/block/$disk_id") == "$disk_path" &&
       $disk_mount == /* && $disk_mount != / && -r $disk_stat ]] ||
        fail 'scratch must be on the named dedicated whole virtio disk'
    for item in "$disk_path"/*/partition "$disk_path"/holders/*; do
        [[ ! -e $item ]] || fail 'measured disk has a partition or block holder'
    done
    awk -v device="$disk_id" '$3 == device { n++ } END { exit (n != 1) }' /proc/self/mountinfo ||
        fail 'expected a single measured filesystem mount'
fi

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/fixture.sh"
declare -A ports=(
    [edge0]=$base [edge1]=$((base + 1)) [cas0]=$((base + 2)) [cas1]=$((base + 3))
    [ac0]=$((base + 4)) [ac1]=$((base + 5))
)
declare -A jobs pins seen
actors=(edge0 edge1 ac0 ac1 cas0 cas1)
run=$(mktemp -d -- "$scratch/forge-large-outputs.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
workspace=$run/workspace layout=$run/layout phase=setup
mkdir -- "$run"/{home,tmp,workspace,spool0,spool1}
clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$run/home" TMPDIR="$run/tmp")
if [[ $disk_stat ]]; then
    printf 'scope=whole-guest-device\nstat=%s\nmajor_minor=%s\nscratch=%s\n' \
        "$disk_stat" "$disk_id" "$scratch" >"$run/device.info"
    sha256sum -- "$disk_deltas" >"$run/disk-deltas.sha256"
fi

check_disk() {
    [[ $(stat -c '%Hd:%Ld' -- "$scratch") == "$disk_id" &&
       $(realpath -e -- "$disk_stat") == "$disk_path/stat" ]] ||
        fail 'measured device changed'
}
disk_sample() {
    local row
    check_disk
    row=$(timeout -k 1s 5s head -c 1025 -- "$disk_stat") || fail 'cannot sample measured device'
    [[ -n $row && ${#row} -lt 1024 ]] || fail 'invalid measured device sample size'
    printf '%s\n' "$row"
}
disk_sync() {
    check_disk
    timeout -k 2s 15s sync -f "$scratch" || fail 'measured filesystem sync failed'
}
disk_finish() {
    local tag=$1 before=$2 after drained prefix=$run/$1.disk
    after=$(disk_sample)
    disk_sync
    drained=$(disk_sample)
    printf '%s\n' "$before" >"$prefix.before.stat"
    printf '%s\n' "$after" >"$prefix.after.stat"
    printf '%s\n' "$drained" >"$prefix.drained.stat"
    # Zero leaves write amplification unset. Materialized output sizes
    # would be the wrong denominator for these aggregate device windows.
    timeout -k 1s 5s "${clean[@]}" "$disk_deltas" "$prefix.before.stat" "$prefix.after.stat" 0 \
        >"$prefix.build.json" && [[ -s $prefix.build.json ]] || fail "$tag invalid build device window"
    timeout -k 1s 5s "${clean[@]}" "$disk_deltas" "$prefix.after.stat" "$prefix.drained.stat" 0 \
        >"$prefix.drain.json" && [[ -s $prefix.drain.json ]] || fail "$tag invalid drain device window"
}

dial() {
    timeout -k 1s 1s env -i PATH=/usr/bin:/bin LC_ALL=C /bin/bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$1"
}
closed() {
    local error rc=0
    error=$(dial "$1" 2>&1) || rc=$?
    [[ $rc == 1 && $error == *'Connection refused'* ]] || fail "expected closed loopback port $1"
}
cleanup() {
    local rc=$? actor pid deadline
    trap - EXIT
    trap '' HUP INT TERM
    for actor in "${actors[@]}"; do
        pid=${jobs[$actor]-}
        [[ ! $pid ]] || kill -TERM "$pid" 2>/dev/null || :
    done
    deadline=$((SECONDS + 20))
    for actor in "${actors[@]}"; do
        pid=${jobs[$actor]-}
        [[ $pid ]] || continue
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            kill -KILL "$pid" 2>/dev/null || :
            printf 'Forced stop of %s (PID %s).\n' "$actor" "$pid" >&2
            rc=1
            local reap_by=$((SECONDS + 2))
            while kill -0 "$pid" 2>/dev/null && ((SECONDS < reap_by)); do sleep .1; done
            if kill -0 "$pid" 2>/dev/null; then
                printf 'Trial child %s did not exit.\n' "$pid" >&2
                continue
            fi
        fi
        wait "$pid" || rc=1
    done
    if ((rc)); then printf 'Trial failed in %s. Evidence retained at %s\n' "$phase" "$run" >&2; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' HUP TERM

start() {
    local actor=$1 port=${ports[$1]} log=$run/$phase-$1 pid address deadline
    shift
    closed "$port"
    (ulimit -f 262144; exec "${clean[@]}" "$@") >"$log.out" 2>"$log.err" &
    pid=$!
    jobs[$actor]=$pid
    deadline=$((SECONDS + 20))
    while ((SECONDS < deadline)); do
        kill -0 "$pid" 2>/dev/null || fail "$actor exited before readiness"
        if [[ -s $log.out ]] && IFS= read -r address <"$log.out"; then
            [[ $address == "127.0.0.1:$port" ]] || fail "$actor announced an unexpected listener"
            if dial "$port" 2>/dev/null && kill -0 "$pid" 2>/dev/null; then return; fi
        fi
        sleep .1
    done
    fail "$actor readiness expired"
}
stop() {
    local actor=$1 pid=${jobs[$1]} deadline=$((SECONDS + 20))
    kill -TERM "$pid" || fail "$actor exited before stop"
    while kill -0 "$pid" 2>/dev/null; do
        ((SECONDS < deadline)) || fail "$actor did not stop"
        sleep .1
    done
    unset 'jobs[$actor]'
    wait "$pid" || fail "$actor did not stop cleanly"
    closed "${ports[$actor]}"
}
operator() {
    local tag=$1
    shift
    (ulimit -f 262144; exec timeout -k 2s 20s "${clean[@]}" "$forge" "$@") \
        >"$run/$tag.out" 2>"$run/$tag.err" || fail "$tag command failed"
    [[ ! -s $run/$tag.err ]] || fail "$tag emitted diagnostics"
}
prepare() {
    local actor=$1 pin
    shift
    mkdir -- "$run/$actor"
    operator "prepare-$actor" prepare-member "$@" "$run/$actor"
    pin=$(<"$run/prepare-$actor.out")
    [[ $(wc -l <"$run/prepare-$actor.out") == 1 && $pin =~ ^[0-9a-f]{64}$ &&
       $pin =~ [1-9a-f] && ! ${seen[$pin]+x} ]] || fail "invalid or duplicate pin for $actor"
    seen[$pin]=1
    pins[$actor]=$pin
}
start_cas() {
    start "$1" FORGE_LARGE_BLOBS=1 FORGE_REQUIRE_EXISTING_STORE=1 FORGE_MAX_BYTES=134217728 \
        "$forge" "$run/$1" "${ports[$1]}"
}
volumes() {
    local owner
    for owner in cas0 cas1; do
        stat -c '%d:%i %n' -- "$run/$owner/"{payload.v1.seg,index.large.v1.redb}
    done
}

# Independent digest oracle for 16 MiB of zero bytes plus seed.txt, and
# for the separate short canary. The first digest byte selects the slot.
declare -A sizes=([affected]=16777254 [healthy]=34)
declare -A hashes=(
    [affected]=48256b4bb844cea6efc681617b9ef4de0bc3537f406af31004da23980b88e261
    [healthy]=bf3706a5bdceecce4b1f30c50eee084ffc79688f05916ff237fb5750e142019a
)
build() {
    local tag=$1 edge=$2 uploads=$3 hits=$4 locals=$5 out name before rc=0
    shift 5
    phase=$tag
    local output_base=$run/base-$tag count=$# base_only=$((2 - $#))
    local -a targets=()
    for name; do targets+=("//:$name"); done
    [[ ! -e $output_base && ! -L $output_base ]] || fail "$tag would reuse its output base"
    if [[ $disk_stat ]]; then
        disk_sync
        before=$(disk_sample)
    fi
    (
        cd -- "$workspace"
        ulimit -f 262144
        exec timeout -k 5s 120s "${clean[@]}" "$bazel" --batch --ignore_all_rc_files \
            --host_jvm_args=-Xmx512m --output_user_root="$run/bazel" --output_base="$output_base" \
            build "${targets[@]}" --noenable_bzlmod --repository_disable_download --jobs=2 \
            --color=no --curses=no --noshow_progress --spawn_strategy=local \
            --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C \
            --remote_cache="grpc://127.0.0.1:${ports[$edge]}" --remote_accept_cached \
            --noremote_local_fallback --remote_retries=0 "$uploads" --noexperimental_remote_cache_async \
            --noremote_cache_compression --remote_download_outputs=all \
            --execution_log_json_file="$run/$tag.json"
    ) >"$run/$tag.log" 2>&1 || rc=$?
    if [[ $disk_stat ]]; then disk_finish "$tag" "$before"; fi
    ((rc == 0)) || fail "$tag Bazel build failed (exit $rc)"
    local grep_status=0
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)|java\.io\.IOException' "$run/$tag.log" || grep_status=$?
    [[ $grep_status == 1 ]] || fail "$tag logged a cache or build error"
    out=$(realpath -e -- "$workspace/bazel-bin")
    [[ $out == "$output_base/"* ]] || fail "$tag outputs escaped the fresh base"
    for name; do
        check_bytes "$out/$name.bin" "${sizes[$name]}" "${hashes[$name]}" ||
            fail "$tag materialized wrong bytes for $name"
        printf '%s  %s  %s\n' "${hashes[$name]}" "${sizes[$name]}" "$name.bin"
    done >"$run/$tag.outputs"
    operator "$tag-explain" explain "$run/seed.json" "$run/$tag.json"
    local report=$run/$tag-explain.out
    grep -Fxq "Records before/after: 2/$count | unkeyed: 0/0 | explicitly noncacheable: 0/0" "$report" &&
        grep -Fxq "After outcomes | remote hits: $hits | disk hits: 0 | local executions: $locals | remote executions: 0 | unknown outcomes: 0" "$report" &&
        grep -Fxq "Keys matched: $count | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: $base_only | after only: 0" "$report" ||
        fail "$tag action outcomes or identities differed"
    printf '%s on %s verified with %s remote hits and %s local executions\n' "$tag" "$edge" "$hits" "$locals"
}

for actor in "${actors[@]}"; do closed "${ports[$actor]}"; done
((16#${hashes[affected]:0:2} % 2 == 0 && 16#${hashes[healthy]:0:2} % 2 == 1)) ||
    fail 'fixture digests do not select distinct CAS owners'
timeout -k 2s 15s "${clean[@]}" "$bazel" --version >"$run/bazel-version" 2>&1
grep -Fxq 'bazel 7.6.1' "$run/bazel-version" || fail 'expected Bazel 7.6.1'
sha256sum -- "$forge" "$bazel" >"$run/executables.sha256"
: >"$workspace/WORKSPACE"
printf '%s\n' 'forge disposable large fixture seed 0' >"$workspace/seed.txt"
printf '%s\n' 'forge disposable healthy canary 2' >"$workspace/canary.txt"
cat >"$workspace/BUILD.bazel" <<'BUILD'
genrule(
    name = "affected",
    srcs = ["seed.txt"],
    outs = ["affected.bin"],
    cmd = "(dd if=/dev/zero bs=1048576 count=16 status=none && cat $(location seed.txt)) > $@",
)

genrule(
    name = "healthy",
    srcs = ["canary.txt"],
    outs = ["healthy.bin"],
    cmd = "cp $(location canary.txt) $@",
)
BUILD
for slot in 0 1; do
    prepare "cas$slot" --large
    prepare "ac$slot"
    start_cas "cas$slot"
done
operator layout disposable-large-layout "$layout" \
    "${ports[cas0]}=${pins[cas0]},${ports[cas1]}=${pins[cas1]}" \
    "${ports[ac0]}=${pins[ac0]},${ports[ac1]}=${pins[ac1]}"
sha256sum -- "$layout" >"$run/layout.sha256"
for slot in 0 1; do
    operator "bind-$slot" disposable-bind "$layout" "${ports[ac$slot]}" "$run/ac$slot"
    start "ac$slot" "$forge" disposable-actions "$layout" "${ports[ac$slot]}" "$run/ac$slot"
    start "edge$slot" "$forge" disposable-edge "$layout" "${ports[edge$slot]}" --spool "$run/spool$slot"
done
build seed edge0 --remote_upload_local_results 0 2 affected healthy
build warm-edge0 edge0 --noremote_upload_local_results 2 0 affected healthy
build warm-edge1 edge1 --noremote_upload_local_results 2 0 affected healthy
volumes >"$run/volumes.before"

phase=outage
stop cas0
# Single-target builds prove exactly which action ran during the outage.
build outage-affected edge1 --noremote_upload_local_results 0 1 affected
build outage-healthy edge0 --noremote_upload_local_results 1 0 healthy
closed "${ports[cas0]}"

phase=rejoin
start_cas cas0
volumes >"$run/volumes.after"
cmp -s -- "$run/volumes.before" "$run/volumes.after" || fail 'CAS store files changed identity'
sha256sum --check --status "$run/layout.sha256" || fail 'the pinned layout changed'
build rejoin-edge0 edge0 --noremote_upload_local_results 2 0 affected healthy
build rejoin-edge1 edge1 --noremote_upload_local_results 2 0 affected healthy
phase=cleanup
for actor in "${actors[@]}"; do stop "$actor"; done
printf 'FORGE_DISPOSABLE_LARGE_OUTPUTS_PASS %s\n' "$run"
