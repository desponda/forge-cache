#!/usr/bin/env bash
# See native/service/examples/bazel-evidence/COST.md for the corpus and phases.
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin
unset CDPATH

usage() {
    printf '%s\n' 'Usage: bash build-cost.sh ABS_FORGE ABS_BAZEL_EVIDENCE ABS_BAZEL ABS_SCRATCH ABS_CACHE one|three'
}
fail() { printf 'build-cost: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 6 ]]; then usage >&2; exit 2; fi
forge=$1 evidence=$2 bazel=$3 scratch=$4 cache=$5 arm=$6
case $arm in
    one) ports=(19101) ;;
    three) ports=(19101 19102 19103) ;;
    *) fail 'expected arm one or three' ;;
esac
phase=setup
completed=0
declare -a pids=()
cleanup() {
    local rc=$? i pid deadline
    trap - EXIT
    trap '' HUP INT TERM
    for ((i=${#ports[@]}; i>=0; i--)); do
        if [[ ${pids[i]-} ]]; then kill -TERM "${pids[i]}" 2>/dev/null || :; fi
    done
    deadline=$((SECONDS + 35))
    for pid in ${pids[@]+"${pids[@]}"}; do
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            kill -KILL "$pid" 2>/dev/null || :
            rc=1
            printf 'build-cost: forced stop of trial process %s\n' "$pid" >&2
        else
            wait "$pid" || rc=1
        fi
    done
    if ((rc)); then
        printf 'build-cost: failed in %s (exit %d)\n' "$phase" "$rc" >&2
        printf '{"schema":"forge-bazel-build-cost-v2","arm":"%s","status":"failed","phase":"%s","verified_builds":%d,"exit":%d}\n' \
            "$arm" "$phase" "$completed" "$rc"
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' HUP TERM

[[ $(uname -s) == Linux && $EUID != 0 && -r /proc/uptime ]] ||
    fail 'requires unprivileged Linux with procfs'
for tool in "$forge" "$evidence" "$bazel"; do
    [[ $tool == /* && -f $tool && -x $tool ]] || fail "expected an absolute executable: $tool"
done
[[ $(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]') == 7f454c46 ]] &&
    grep -aFq 'A-server.jar' "$bazel" || fail 'expected the standalone Linux Bazel binary'
for dir in "$scratch" "$cache"; do
    [[ $dir == /* && -d $dir && -O $dir && -w $dir ]] ||
        fail "expected an existing owned writable absolute directory: $dir"
    entry=$(find "$dir/" -mindepth 1 -maxdepth 1 -printf x -quit)
    [[ -z $entry ]] || fail "expected an empty directory: $dir"
done
scratch=$(realpath -e -- "$scratch")
cache=$(realpath -e -- "$cache")
[[ $scratch != / && $cache != / && ! $scratch -ef $cache &&
   $scratch/ != "$cache/"* && $cache/ != "$scratch/"* ]] ||
    fail 'scratch and cache must be separate, non-nested directories'
[[ $(findmnt -n -T "$cache" -o FSTYPE) == ext4 ]] || fail 'cache must be on ext4'

# Attribute device counters only on a dedicated whole virtio disk. A
# different filesystem number alone cannot rule out shared backing storage.
disk_stat=
meter=${evidence%/*}/disk-deltas
if [[ ${FORGE_COST_DISK_STAT+x} ]]; then
    [[ -f $meter && -x $meter ]] || fail 'expected disk-deltas alongside bazel-evidence'
    disk_stat=$FORGE_COST_DISK_STAT
    [[ $disk_stat =~ ^/sys/class/block/vd[a-z]/stat$ && -r $disk_stat ]] ||
        fail 'FORGE_COST_DISK_STAT must name a readable /sys/class/block/vd[a-z]/stat'
    disk_path=$(realpath -e -- "${disk_stat%/stat}")
    cache_device=$(stat -c '%Hd:%Ld' -- "$cache")
    cache_path=$(realpath -e -- "/sys/dev/block/$cache_device")
    [[ $cache_path == "$disk_path" ]] || fail 'cache requires its own whole virtio disk'
    for item in "$disk_path"/*/partition "$disk_path"/holders/*; do
        [[ ! -e $item ]] || fail 'measured disk has a partition or a block device holder'
    done
    awk -v device="$cache_device" '$3 == device { n++ } END { exit (n != 1) }' /proc/self/mountinfo ||
        fail 'expected a single cache device mount'
    scratch_device=$(stat -c '%Hd:%Ld' -- "$scratch")
    scratch_path=$(realpath -e -- "/sys/dev/block/$scratch_device") ||
        fail 'scratch requires an independent virtio disk'
    [[ $scratch_path == */block/vd[a-z] && $scratch_path != "$disk_path" ]] ||
        fail 'scratch requires a separate whole virtio disk'
    [[ $(findmnt -n -T "$scratch" -o FSTYPE) == ext4 ]] || fail 'measured scratch must be on ext4'
fi

router=19090
for port in "$router" "${ports[@]}"; do
    rc=0
    probe=$(timeout -k 1s 2s bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$port" 2>&1) || rc=$?
    [[ $rc == 1 && $probe == *'Connection refused'* ]] || fail "expected free loopback port $port"
done

mkdir -m 700 -- "$scratch/"{home,tmp,user} "$cache/authority"
printf 'build-cost evidence: %s\nbuild-cost stores: %s\n' "$scratch" "$cache" >&2
clean=(env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$scratch/home" TMPDIR="$scratch/tmp")
log_limit=1048576

# Short commands write only a bounded diagnostic or report. The timeout owns
# the child, and pipefail propagates its exit status.
logged() {
    local log=$1 limit=$2
    shift 2
    "$@" 2>&1 | head -c "$((limit + 1))" >"$log" || return
    [[ $(wc -c <"$log") -le $limit ]] || fail "oversized log: $log"
}

start() {
    local tag=$1 port=$2 pid line deadline
    shift 2
    # Copy short pipe reads immediately. A buffered reader can withhold
    # the only readiness line until after the service exits.
    "${clean[@]}" "$@" \
        > >(dd bs=4096 iflag=count_bytes count="$((log_limit + 1))" status=none >"$scratch/$tag.stdout") \
        2> >(dd bs=4096 iflag=count_bytes count="$((log_limit + 1))" status=none >"$scratch/$tag.stderr") &
    pid=$!
    pids+=("$pid")
    deadline=$((SECONDS + 20))
    while ((SECONDS < deadline)); do
        kill -0 "$pid" 2>/dev/null || fail "$tag exited during startup"
        if [[ -s $scratch/$tag.stdout ]] && IFS= read -r line <"$scratch/$tag.stdout"; then
            [[ $line == "127.0.0.1:$port" ]] || fail "$tag announced an unexpected listener"
            if timeout -k 1s 2s bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$port" 2>/dev/null &&
                kill -0 "$pid" 2>/dev/null; then return; fi
        fi
        sleep .1
    done
    fail "$tag did not announce readiness"
}

check_live() {
    local pid
    for pid in ${pids[@]+"${pids[@]}"}; do kill -0 "$pid" || fail "trial process $pid exited"; done
}

stop_fleet() {
    local i pid deadline
    for ((i=${#pids[@]}-1; i>=0; i--)); do
        pid=${pids[i]}
        kill -TERM "$pid" || fail "trial process $pid exited before stop"
        deadline=$((SECONDS + 35))
        while kill -0 "$pid" 2>/dev/null; do
            ((SECONDS < deadline)) || fail "trial process $pid did not stop"
            sleep .1
        done
        unset 'pids[i]'
        wait "$pid" || fail "trial process $pid did not stop cleanly"
    done
}

start_fleet() {
    local tag=$1 strict=$2 port
    for port in "${ports[@]}"; do
        start "owner-$port-$tag" "$port" FORGE_REQUIRE_EXISTING_STORE=1 \
            FORGE_MAX_BYTES=402653184 "$forge" "$cache/owner-$port" "$port"
    done
    if [[ $arm == one ]]; then
        if [[ $strict == 0 ]]; then
            logged "$scratch/init.log" 16384 timeout -k 2s 30s "${clean[@]}" \
                "$forge" disposable-init "$cache/authority" "${ports[@]}"
        fi
        start "router-$tag" "$router" "$forge" disposable-router "$cache/authority" "$router"
    else
        start "router-$tag" "$router" FORGE_MIRROR_ACKS=3 FORGE_REQUIRE_EXISTING_STORE="$strict" \
            "$forge" cluster "$cache/authority" "$router" 19101,19102,19103
        logged "$scratch/pins-$tag.json" 16384 timeout -k 2s 15s "${clean[@]}" \
            "$forge" cluster-health "$cache/authority"
    fi
}

store_identity() {
    local port
    for port in "${ports[@]}"; do
        stat -c '%d:%i %n' -- "$cache/owner-$port/"{payload.v1.seg,index.v1.redb}
    done
    stat -c '%d:%i %n' -- "$cache/authority/"{payload.v1.seg,index.v1.redb}
}

pin_receipt() {
    local port pin offset=25
    local roster=$cache/authority/placement.v1
    sha256sum -- "$roster"
    if [[ $arm == three ]]; then sha256sum -- "$cache/authority/members.v1"; fi
    for port in "${ports[@]}"; do
        pin=$(<"$scratch/owner-$port.pin")
        if [[ $arm == one ]]; then
            grep -Fxq "$port $pin" "$roster" || fail 'disposable enrollment did not preserve the prepared pin'
        else
            # Fixed v1 roster starts with 17 magic bytes and generation u64.
            [[ $(od -An -v -tx1 -j "$offset" -N32 -- "$cache/authority/members.v1" |
                tr -d '[:space:]') == "$pin" ]] || fail "unexpected enrolled pin for $port"
            offset=$((offset + 32))
        fi
    done
}

uptime_ms() {
    local clock rest
    read -r clock rest </proc/uptime
    [[ $clock =~ ^([0-9]+)\.([0-9]{2})$ ]] || fail 'invalid uptime clock'
    printf '%s\n' "$((10#${BASH_REMATCH[1]} * 1000 + 10#${BASH_REMATCH[2]} * 10))"
}

disk_snapshot() {
    timeout -k 2s 15s sync -f "$cache"
    timeout -k 1s 5s head -c 1025 -- "$disk_stat" >"$1"
}

build() {
    local name=$1 hits=$2 locals=$3 logical=$4 begin end stamp hash disk=null
    local -a remote=()
    phase=$name
    if [[ $name != control ]]; then
        remote=(--remote_cache="grpc://127.0.0.1:$router" --noremote_cache_compression)
        case $name in
            warm|reopen) remote+=(--noremote_upload_local_results) ;;
            *) remote+=(--remote_upload_local_results) ;;
        esac
    fi
    if [[ $disk_stat ]]; then disk_snapshot "$scratch/$name.before.stat"; fi
    begin=$(uptime_ms)
    (
        cd -- "$scratch/fixture"
        # Bound file growth if Bazel misbehaves, including its execution log.
        ulimit -Sf 262144
        logged "$scratch/$name.log" "$log_limit" timeout -k 3s 64s "${clean[@]}" \
            "$bazel" --ignore_all_rc_files --batch --host_jvm_args=-Xmx512m \
            --output_user_root="$scratch/user" --output_base="$scratch/$name" build \
            --noenable_bzlmod --repository_disable_download --noshow_progress --color=no \
            --noexperimental_remote_cache_async --remote_download_outputs=all --jobs=3 \
            --execution_log_json_file="$scratch/$name.json" ${remote[@]+"${remote[@]}"} //:all
    )
    end=$(uptime_ms)
    ((end > begin)) || fail 'build elapsed time was below uptime clock resolution'
    if [[ $disk_stat ]]; then
        disk_snapshot "$scratch/$name.after.stat"
    fi
    local scan=0
    grep -iE '(WARNING:.*(cache|upload|remote|rpc)|ERROR:)' "$scratch/$name.log" >&2 || scan=$?
    [[ $scan == 1 ]] || fail "$name reported or obscured a cache/build error"
    check_live
    logged "$scratch/$name.report" 16384 timeout -k 2s 20s "${clean[@]}" \
        "$evidence" cost-verify "$scratch" "$name"
    IFS= read -r stamp <"$scratch/$name.report"
    [[ $stamp == "$name: $hits remote hits, $locals local executions" &&
       $(wc -l <"$scratch/$name.report") -eq 65 ]] || fail "$name verifier receipt differed"
    tail -n +2 -- "$scratch/$name.report" >"$scratch/$name.artifacts"
    case $name in
        cold|warm) cmp -s -- "$scratch/control.artifacts" "$scratch/$name.artifacts" || fail "$name output manifest differs from control" ;;
        reopen) cmp -s -- "$scratch/edit.artifacts" "$scratch/reopen.artifacts" || fail 'reopen output manifest differs from edit' ;;
    esac
    # Charge the quiesced device interval only to a completed, verified build.
    if [[ $disk_stat ]]; then
        disk=$(timeout -k 1s 5s "${clean[@]}" "$meter" --builds "$scratch/$name.before.stat" "$scratch/$name.after.stat" 1)
    fi
    hash=$(sha256sum <"$scratch/$name.artifacts")
    completed=$((completed + 1))
    printf '{"schema":"forge-bazel-build-cost-v2","arm":"%s","status":"verified","boot_id":"%s","toolset_sha256":"%s","phase":"%s","elapsed_ms":%d,"hits":%d,"local_executions":%d,"new_output_bytes":%d,"artifacts_sha256":"%s","disk":%s}\n' \
        "$arm" "$boot_id" "$toolset_sha256" "$name" "$((end - begin))" "$hits" "$locals" "$logical" "${hash%% *}" "$disk"
}

logged "$scratch/bazel-version" 16384 timeout -k 3s 10s "${clean[@]}" "$bazel" --version
grep -Fxq 'bazel 7.6.1' "$scratch/bazel-version" || fail 'expected Bazel 7.6.1'
tools=("$forge" "$evidence" "$bazel")
if [[ $disk_stat ]]; then tools+=("$meter"); fi
sha256sum -- "${tools[@]}" >"$scratch/executables.sha256"
IFS= read -r boot_id </proc/sys/kernel/random/boot_id
[[ $boot_id =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ ]] ||
    fail 'invalid Linux boot ID'
# Hash the ordered executable digests independent of their paths. GNU
# sha256sum prefixes the checksum with a backslash for escaped filenames.
toolset_sha256=$(awk '{ sub(/^\\/, "", $1); print $1 }' "$scratch/executables.sha256" | sha256sum)
toolset_sha256=${toolset_sha256%% *}
logged "$scratch/fixture.log" 16384 timeout -k 2s 30s "${clean[@]}" "$evidence" cost-fixture "$scratch"
for port in "${ports[@]}"; do
    mkdir -- "$cache/owner-$port"
    logged "$scratch/owner-$port.pin" 256 timeout -k 2s 15s "${clean[@]}" \
        "$forge" prepare-member "$cache/owner-$port"
    [[ $(wc -l <"$scratch/owner-$port.pin") -eq 1 ]] &&
        grep -Exq '[0-9a-f]{64}' "$scratch/owner-$port.pin" || fail "invalid prepared pin for $port"
done
[[ $(sort -u -- "$scratch/"owner-*.pin | wc -l) -eq "${#ports[@]}" ]] || fail 'repeated prepared owner pin'
build control 0 64 0
phase=start
start_fleet initial 0
pin_receipt >"$scratch/pins.initial"
build cold 0 64 16777216
build warm 64 0 0
phase=edit
logged "$scratch/edit-fixture.log" 16384 timeout -k 2s 30s "${clean[@]}" "$evidence" cost-edit "$scratch"
build edit 48 16 4194304
phase=restart
stop_fleet
store_identity >"$scratch/stores.stopped"
start_fleet reopened 1
store_identity >"$scratch/stores.reopened"
cmp -s -- "$scratch/stores.stopped" "$scratch/stores.reopened" || fail 'store identity changed on reopen'
pin_receipt >"$scratch/pins.reopened"
cmp -s -- "$scratch/pins.initial" "$scratch/pins.reopened" || fail 'enrolled ownership changed on reopen'
build reopen 64 0 0
phase=shutdown
stop_fleet
sha256sum --check --status "$scratch/executables.sha256" || fail 'trial executable changed'
for log in "$scratch/"{owner,router}-*.{stdout,stderr}; do
    [[ $(wc -c <"$log") -le $log_limit ]] || fail "oversized service log: $log"
done
printf '{"schema":"forge-bazel-build-cost-v2","arm":"%s","status":"passed","boot_id":"%s","toolset_sha256":"%s","verified_builds":%d}\n' \
    "$arm" "$boot_id" "$toolset_sha256" "$completed"
