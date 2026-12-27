#!/bin/bash
# Real unprivileged Linux installer and pooled large build acceptance.
set -euo pipefail
umask 077
export LC_ALL=C CARGO_NET_OFFLINE=true
unset FORGE_TEAM_PROFILE
die() { printf 'installed large acceptance: %s\n' "$*" >&2; exit 1; }

repair=0
if [[ $# == 5 && $5 == --repair ]]; then
    repair=1
    set -- "${@:1:4}"
fi
[[ $# == 4 && $1 == --disposable-user ]] ||
    die "usage: $0 --disposable-user ABS_BAZEL ABS_QUORUM_AUDIT ABS_EVIDENCE_PARENT [--repair]"
[[ $(uname -s) == Linux && $EUID != 0 && -d $HOME && -O $HOME ]] ||
    die 'use a disposable unprivileged Linux account'
login=$(getent passwd "$EUID") || die 'cannot verify the user manager home'
IFS=: read -r _ _ _ _ _ login_home _ <<<"$login"
[[ $HOME == "$login_home" && $(realpath -e -- "$HOME") == "$HOME" ]] ||
    die 'HOME must be the canonical account home'
for file in "$2" "$3"; do
    [[ $file == /* && -f $file && -x $file ]] || die "expected an absolute executable: $file"
done
[[ $4 == /* && -d $4 && -O $4 && ! -L $4 ]] || die 'expected a private evidence parent'

bazel=$2 audit=$3
checkout=$(cd -- "$(dirname -- "$0")/../.." && pwd -P)
entry=$checkout/team-cache
root=$HOME/.local/state/forge-team-cache
service=$HOME/.local/bin/forge-service
pool=forge-team-pool.service
owner=forge-team-owner@2.service
[[ ! -e $root && ! -L $root && ! -e $service && ! -L $service ]] ||
    die 'a prior installation exists'
for volume in "$HOME" "$4"; do
    free_kib=$(df -Pk -- "$volume" | awk 'END {print $4}')
    [[ $free_kib =~ ^[0-9]+$ ]] && ((free_kib >= 3145728)) ||
        die "need 3 GiB free on $volume, excluding the reused Cargo target"
done
run=$(mktemp -d "$4/forge-installed-large.XXXXXXXX")
run=$(realpath -e -- "$run")
started=0
impostor=
cleanup() {
    local rc=$?
    trap - EXIT
    trap '' HUP INT TERM
    if [[ -n $impostor ]]; then
        kill -TERM "$impostor" 2>/dev/null || :
        wait "$impostor" || :
    fi
    if ((started)); then
        timeout -k 2s 145s "$entry" stop >"$run/cleanup.out" 2>"$run/cleanup.err" || rc=1
    fi
    printf 'Installed large evidence retained in %s\n' "$run"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 143' TERM HUP
trap 'exit 130' INT

mkdir "$run/project" "$run/bazel-home" "$run/bazel-tmp"
timeout -k 2s 30s rustc --edition 2024 -C opt-level=2 \
    "$checkout/test/try-forge/large/artifact.rs" -o "$run/project/artifactgen"
printf 'workspace(name = "forge_installed_large")\n' >"$run/project/WORKSPACE"
cat >"$run/project/BUILD" <<'BUILD'
genrule(
    name = "fixture",
    outs = ["artifact.bin", "companion.txt"],
    tools = [":artifactgen"],
    cmd = "$(execpath :artifactgen) $(@D)/artifact.bin $(@D)/companion.txt",
)
BUILD
cat >"$run/expected.sha256" <<'DIGESTS'
bbb10cc5eeae8eb20b4cf6474af9a94c4c1304b87d17eb23a611960db85df43c  artifact.bin
3b37dfc249b1f6a13a981414097b13e374ab17df591eecb8f0b71d595e3dcfa5  companion.txt
DIGESTS

start() {
    local phase=$1
    started=1
    timeout -k 2s 480s "$entry" start >"$run/$phase.start" 2>"$run/$phase.start.err"
    [[ $(cat "$run/$phase.start") == grpc://127.0.0.1:19000 ]]
}
stop() {
    local phase=$1
    timeout -k 2s 145s "$entry" stop >"$run/$phase.stop" 2>"$run/$phase.stop.err"
    started=0
}
quorum() {
    local verb=$1
    shift
    timeout -k 2s 25s env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
        "$service" "$verb" "$root/quorum.conf" "$@"
}

slots() {
    local pid child worker slot dir expected_pin entries
    local -a children args
    local -A slots=()
    pid=$(timeout -k 1s 3s systemctl --user show "$pool" --property=MainPID --value)
    [[ $pid =~ ^[1-9][0-9]*$ ]] || die 'missing pool PID'
    read -r -a children <"/proc/$pid/task/$pid/children" || [[ ${#children[@]} == 2 ]]
    [[ ${#children[@]} == 2 ]] || die 'expected exactly two router workers'
    for child in "${children[@]}"; do
        mapfile -d '' -t args <"/proc/$child/cmdline"
        [[ $(readlink "/proc/$child/exe") == "$service" && ${args[1]-} == quorum-pool-worker &&
           ${args[2]-} == "$pid" && ${args[3]-} == "$root/quorum.conf" && ${args[4]-} == 19000 &&
           ${args[6]-} =~ ^[0-9a-f]{64}:([01]):[0-9]+:[0-9]+:[0-9]+:[0-9]+$ ]] ||
            die 'unexpected worker identity'
        slot=${BASH_REMATCH[1]}
        [[ -z ${slots[$slot]+present} ]] || die 'duplicate scratch slot'
        dir=$root/router-scratch/worker-$slot
        expected_pin="$slot:$(stat -c '%d:%i' -- "$root/router-scratch"):$(stat -c '%d:%i' -- "$dir")"
        [[ ${args[6]#*:} == "$expected_pin" ]] || die 'worker scratch pin differs from its installed directory'
        slots[$slot]=$child
    done
    worker=$(readlink "/proc/${slots[0]}/fd/0")
    [[ $worker == socket:* && $(readlink "/proc/${slots[1]}/fd/0") == "$worker" ]] ||
        die 'workers lack a common listener'
    for slot in 0 1; do
        dir=$root/router-scratch/worker-$slot
        [[ -d $dir && ! -L $dir ]] || die 'missing worker scratch'
        entries=$(find "$dir" -mindepth 1 -maxdepth 1 -print -quit)
        [[ -z $entries ]] || die 'dirty worker scratch'
        stat -c '%d:%i' -- "$dir"
    done
}
receipt() {
    local phase=$1
    quorum quorum-status >"$run/$phase.status"
    quorum quorum-inventory receipts 16 - >"$run/$phase.receipts"
    quorum quorum-inventory actions 16 - >"$run/$phase.actions"
    quorum quorum-capacity >"$run/$phase.capacity"
    grep -oE '"expected_member":"[0-9a-f]{64}"' "$run/$phase.capacity" >"$run/$phase.pins"
    [[ $(wc -l <"$run/$phase.pins") == 3 && $(sort -u "$run/$phase.pins" | wc -l) == 3 ]] ||
        die 'expected three distinct installed owner pins'
    timeout -k 2s 10s "$audit" large-action seeded "$run/$phase.status" \
        "$run/$phase.receipts" "$run/$phase.actions" >"$run/$phase.catalog"
}
refused() {
    local phase=$1 diagnostic=$2 rc=0
    shift 2
    timeout -k 2s 25s "$@" >"$run/$phase.out" 2>"$run/$phase.err" || rc=$?
    [[ $rc == 1 && ! -s $run/$phase.out ]] &&
        grep -Fq -- "$diagnostic" "$run/$phase.err" ||
        die "$phase did not return the expected refusal (exit $rc)"
}

owner_pid() {
    timeout -k 1s 3s systemctl --user show "$owner" --property=MainPID --value
}

wait_owner() {
    local phase=$1 old=${2:-0} pid deadline=$((SECONDS + 35))
    while ((SECONDS < deadline)); do
        pid=$(owner_pid) || return
        if [[ $pid =~ ^[1-9][0-9]*$ && $pid != "$old" ]] &&
            quorum quorum-health >"$run/$phase.health" 2>"$run/$phase.health.err"; then
            timeout -k 1s 5s "$audit" large-health "$run/$phase.health"
            return
        fi
        sleep .2
    done
    die 'installed owner did not rejoin under its original large pin'
}

owner_directory_matches() {
    local process=$1 argument=$2
    local expected=$root/owner-2 mount=${root%/*} leaf=${root##*/}
    [[ $argument != "$expected" ]] || return 0

    # The unit keeps the mount on FD 7 across exec. Resolve that descriptor
    # in the owner process, where /proc/self in its command line refers.
    local fd=$process/fd/7 pinned mount_id held device owner_device
    pinned=$fd/$leaf/owner-2
    [[ $argument == "/proc/self/fd/7/$leaf/owner-2" &&
       -d $fd && $fd -ef $mount &&
       -d $expected && ! -L $root && ! -L $expected && $pinned -ef $expected ]] || return 1
    mount_id=$(timeout -k 1s 3s findmnt --mountpoint "$mount" --submounts --noheadings --raw --output ID) || return 1
    held=$(awk '$1 == "mnt_id:" { print $2 }' "$process/fdinfo/7") || return 1
    device=$(stat -Lc '%d' -- "$fd") && owner_device=$(stat -Lc '%d' -- "$pinned") || return 1
    [[ $mount_id =~ ^[1-9][0-9]*$ && $held == "$mount_id" && $owner_device == "$device" ]]
}

kill_owner() {
    local pid
    local -a args
    pid=$(owner_pid)
    [[ $pid =~ ^[1-9][0-9]*$ && $(readlink "/proc/$pid/exe") == "$service" ]] ||
        die 'could not confirm the disposable owner PID'
    mapfile -d '' -t args <"/proc/$pid/cmdline"
    [[ ${#args[@]} == 3 && ${args[2]} == 19102 ]] &&
        owner_directory_matches "/proc/$pid" "${args[1]}" ||
        die 'could not confirm the disposable owner directory and port'
    [[ $(owner_pid) == "$pid" ]] || die 'disposable owner PID changed while checking its directory'
    kill -KILL "$pid"
    wait_owner crash-rejoin "$pid"
}

wrong_profile_owner() {
    local deadline rc=0
    timeout -k 2s 40s systemctl --user stop "$owner"
    mkdir "$run/ordinary" "$run/cold-probe-scratch"
    timeout -k 2s 10s env -i PATH=/usr/bin:/bin LC_ALL=C "$service" \
        prepare-member "$run/ordinary" >"$run/ordinary.pin"
    timeout -k 2s 45s env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_REQUIRE_EXISTING_STORE=1 \
        "$service" "$run/ordinary" 19102 >"$run/ordinary.out" 2>"$run/ordinary.err" &
    impostor=$!
    deadline=$((SECONDS + 10))
    until grep -Fxq 127.0.0.1:19102 "$run/ordinary.out"; do
        kill -0 "$impostor" && ((SECONDS < deadline)) || die 'standard control owner did not start'
        sleep .1
    done

    # A real standard owner is reachable at the exact port. A cold large
    # router must reject its actual pin/profile and publish no readiness.
    refused wrong-profile 'large catalog owner 2' env -i PATH=/usr/bin:/bin LC_ALL=C \
        FORGE_MIRROR_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$run/cold-probe-scratch" \
        "$service" quorum-router "$root/quorum.conf" 0
    kill -TERM "$impostor"
    wait "$impostor" || rc=$?
    impostor=
    [[ $rc == 0 || $rc == 143 ]] || die "standard control did not stop: $rc"
    timeout -k 2s 40s systemctl --user start "$owner"
    wait_owner profile-rejoin
}

owner_closed() {
    local slot=$1 listeners
    listeners=$(timeout -k 1s 3s ss -H -ltn "sport = :$((19100 + slot))")
    [[ -z $listeners ]] || die "owner $slot still has a listening socket"
}

stop_owner() {
    local slot=$1
    timeout -k 2s 40s systemctl --user stop "forge-team-owner@$slot.service"
    owner_closed "$slot"
}

debt_key() {
    local bytes=$1 escapes= i
    for ((i=0; i<${#bytes}; i+=2)); do
        escapes+="\x${bytes:i:2}"
    done
    # Pipe binary bytes directly. Bash variables cannot hold the resulting NULs.
    printf '/forge/v1/d/%b' "$escapes" | base64 -w0
}

repair_outputs() {
    local hash path size encoded row deadline
    stop_owner 2
    build degraded --remote_upload_local_results expected-action-refusal
    owner_closed 2
    voters degraded
    quorum quorum-status >"$run/degraded.status"
    grep -Eq '"actions":0[,}]' "$run/degraded.status" &&
        grep -Eq '"repairs":[1-9][0-9]*[,}]' "$run/degraded.status" ||
        die 'expected published CAS debt and no action during the outage'

    # Read only the bounded repair-row keys from the installed voter quorum.
    timeout -k 1s 8s env -i PATH=/usr/bin:/bin LC_ALL=C "$HOME/.local/bin/etcdctl" \
        --endpoints=http://127.0.0.1:2379,http://127.0.0.1:2381,http://127.0.0.1:2383 \
        --dial-timeout=2s --command-timeout=5s --write-out=json \
        get /forge/v1/d/ --prefix --keys-only --limit=16 >"$run/degraded.debt"
    while read -r hash path; do
        case $path in
            artifact.bin) size=134217728 ;;
            companion.txt) size=31 ;;
            *) die 'unexpected fixture output' ;;
        esac
        printf -v row '%s%016x' "$hash" "$size"
        encoded=$(debt_key "$row")
        grep -Fq -- "\"key\":\"$encoded\"" "$run/degraded.debt" ||
            die "missing exact repair ticket for $path"
    done <"$run/expected.sha256"

    timeout -k 2s 40s systemctl --user start "$owner"
    # The pinned health auditor also requires zero debt. Keep the last report
    # for inspection and give the streaming copy time to settle.
    deadline=$((SECONDS + 120))
    until quorum quorum-health >"$run/repair.health" 2>"$run/repair.health.err" &&
          timeout -k 1s 5s "$audit" large-health "$run/repair.health" >"$run/repair.audit"; do
        ((SECONDS < deadline)) || die 'repair did not converge with the original owner'
        sleep 1
    done
    voters repaired
    quorum quorum-capacity >"$run/repaired.capacity"
}

owner_usage() {
    local phase=$1
    # An installed large owner has no eviction or reclaim. Restoring a
    # missing manifest would increase its object count even if all chunks
    # were already resident. Also check the committed payload lengths.
    grep -oE '"objects":\{"limit":"[0-9]+","remaining":"[0-9]+","used":"[0-9]+"\}|"committed_end_bytes":"[0-9]+"' \
        "$run/$phase.capacity" >"$run/$phase.owner-usage"
    [[ $(wc -l <"$run/$phase.owner-usage") -eq 6 ]] ||
        die 'expected object counts and committed lengths from all three pinned owners'
}

voters() {
    local phase=$1 port
    timeout -k 1s 12s env -i PATH=/usr/bin:/bin LC_ALL=C "$HOME/.local/bin/etcdctl" \
        --endpoints=http://127.0.0.1:2379,http://127.0.0.1:2381,http://127.0.0.1:2383 \
        --dial-timeout=2s --command-timeout=5s endpoint health \
        >"$run/$phase.voters" 2>"$run/$phase.voters.err" ||
        die "$phase did not confirm all three voter endpoints"
    for port in 2379 2381 2383; do
        grep -Fq "http://127.0.0.1:$port is healthy: successfully committed proposal" \
            "$run/$phase.voters" "$run/$phase.voters.err" ||
            die "$phase did not confirm voter $port"
    done
}

build() (
    local phase=$1 upload=$2 file control=${3-} out scan=0 code=0
    cd "$run/project"
    [[ ! -e $run/$phase && ! -L $run/$phase ]] || die "output base already exists for $phase"
    (ulimit -f 262144; timeout -k 2s 300s env -i PATH=/usr/bin:/bin LC_ALL=C \
        HOME="$run/bazel-home" TMPDIR="$run/bazel-tmp" "$bazel" --ignore_all_rc_files --batch \
        --host_jvm_args=-Xmx512m --output_user_root="$run/bazel-user" --output_base="$run/$phase" \
        build --noenable_bzlmod --repository_disable_download --jobs=1 --noshow_progress --color=no \
        --remote_cache=grpc://127.0.0.1:19000 "$upload" --noremote_cache_compression \
        --noexperimental_remote_cache_async --remote_download_outputs=all \
        --execution_log_json_file="$run/$phase.json" //:fixture) >"$run/$phase.log" 2>&1 || code=$?
    if [[ $control == expected-action-refusal ]]; then
        # Bazel may report the intentional AC refusal as a cache warning or
        # a build failure. The caller requires exact debt and no action.
        [[ $code == 0 || $code == 1 ]] || die "$phase Bazel exited with $code"
    else
        [[ $code == 0 ]] || die "$phase Bazel exited with $code"
        grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)' "$run/$phase.log" || scan=$?
        [[ $scan == 1 ]] || die "could not verify a clean $phase build"
    fi
    out=$(realpath -e bazel-bin)
    [[ $out == "$run/$phase/"* ]] || die 'unexpected Bazel output base'
    for file in "$out"/{artifact.bin,companion.txt}; do
        [[ -f $file && ! -L $file ]] || die "$phase output is missing or is a symlink"
    done
    (cd "$out" && sha256sum -c "$run/expected.sha256") >"$run/$phase.digests"
)

FORGE_TEAM_PROFILE=large start first
voters initial
grep -Fxq forge-team-cache-large-v1 "$root/bootstrap.complete"
sha256sum "$root/quorum.conf" >"$run/bootstrap.sha256"
slots >"$run/first.slots"
if ((repair)); then repair_outputs; fi
build cold --remote_upload_local_results
voters cold
receipt cold
if ((repair)); then
    owner_usage repaired
    owner_usage cold
    cmp "$run/repaired.owner-usage" "$run/cold.owner-usage" ||
        die 'healthy action publication changed owner usage after repair'
fi
refused live-copy 'source bootstrap marker is busy' "$service" team-copy capture "$root" "$run/live-copy"
[[ ! -e $run/live-copy ]]
if ((!repair)); then
    kill_owner
    wrong_profile_owner
    receipt rejoin
    cmp "$run/cold.catalog" "$run/rejoin.catalog"
    cmp "$run/cold.pins" "$run/rejoin.pins"
fi
stop first
refused stopped-copy 'unknown top-level entry' "$service" team-copy capture "$root" "$run/stopped-copy"
[[ ! -e $run/stopped-copy ]]

start reopen
voters reopened
sha256sum -c "$run/bootstrap.sha256"
slots >"$run/reopen.slots"
cmp "$run/first.slots" "$run/reopen.slots"
if ((repair)); then
    receipt reopened
    cmp "$run/cold.catalog" "$run/reopened.catalog"
    cmp "$run/cold.pins" "$run/reopened.pins"
    # With the original survivors stopped, only the repaired owner can
    # supply the action's payloads through the unchanged pooled endpoint.
    stop_owner 1
    stop_owner 3
fi
voters warm-before
build warm --noremote_upload_local_results
voters warm-after
if ((repair)); then
    owner_closed 1
    owner_closed 3
fi
timeout -k 2s 15s "$service" explain "$run/cold.json" "$run/warm.json" >"$run/warm.explain"
grep -Eq '^Records before/after: 1/1 ' "$run/warm.explain"
grep -Fxq 'Before outcomes | remote hits: 0 | disk hits: 0 | local executions: 1 | remote executions: 0 | unknown outcomes: 0' "$run/warm.explain"
grep -Fxq 'After outcomes | remote hits: 1 | disk hits: 0 | local executions: 0 | remote executions: 0 | unknown outcomes: 0' "$run/warm.explain"
if ((!repair)); then
    receipt warm
    cmp "$run/cold.catalog" "$run/warm.catalog"
    cmp "$run/cold.pins" "$run/warm.pins"
fi
stop reopen
printf '%s\n' 'Installed large cache passed exact 128 MiB replay after strict reopen.'
