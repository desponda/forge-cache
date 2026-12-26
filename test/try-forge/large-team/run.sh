#!/bin/bash
# Real Bazel and three real voters on an isolated Linux test volume.
set -euo pipefail
set +m
umask 077
export LC_ALL=C
unset CDPATH

usage() {
    printf 'Usage: %s [--deferred /path/to/test-quorum_pool] FORGE_SERVICE BAZEL RUSTC ETCD ETCDCTL /path/to/quorum-audit\n' "${0##*/}"
}
fail() { printf 'shared large Bazel trial: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
relay_path=
if [[ ${1-} == --deferred ]]; then
    if [[ $# != 8 || $2 != /* ]]; then usage >&2; exit 2; fi
    relay_path=$2
    shift 2
fi
if [[ $# != 6 ]]; then usage >&2; exit 2; fi
[[ $6 = /* ]] || fail 'quorum-audit requires an absolute executable path'
[[ $(uname -s) == Linux ]] && [[ -r /proc/self/stat ]] || fail 'Linux with procfs is required'
for tool in setsid timeout stat sha256sum realpath; do
    command -v "$tool" >/dev/null || fail "missing tool: $tool"
done
executable() {
    local path
    path=$(command -v -- "$1") && path=$(realpath -e -- "$path") &&
        [[ -f $path && -x $path ]] || fail "expected an executable: $1"
    printf '%s\n' "$path"
}
service=$(executable "$1")
bazel=$(executable "$2")
rustc=$(executable "$3")
etcd=$(executable "$4")
etcdctl=$(executable "$5")
auditor=$(executable "$6")
if [[ -n $relay_path ]]; then relay_path=$(executable "$relay_path"); fi
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
fixture="$here/../large/artifact.rs"
[[ -r $fixture ]] || fail 'missing shared large fixture'
magic=$(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]')
[[ $magic == 7f454c46 ]] && grep -aFq 'A-server.jar' "$bazel" ||
    fail 'use a standalone Linux Bazel executable'
scratch=$(realpath -e -- "${TMPDIR:-/tmp}")
free_kib=$(df -Pk -- "$scratch" | awk 'END {print $4}')
[[ $free_kib =~ ^[0-9]+$ ]] && ((free_kib >= 3145728)) || fail 'need 3 GiB free in TMPDIR'

run=$(mktemp -d "$scratch/forge-large-team.XXXXXXXX")
declare -A jobs spool_id
phase=setup
cleanup() {
    local rc=$? pid deadline
    trap - EXIT
    trap '' HUP INT TERM
    for pid in "${jobs[@]}"; do signal_job TERM "$pid"; done
    deadline=$((SECONDS + 45))
    while any_jobs && ((SECONDS < deadline)); do sleep .2; done
    for pid in "${jobs[@]}"; do signal_job KILL "$pid"; done
    deadline=$((SECONDS + 3))
    while any_jobs && ((SECONDS < deadline)); do sleep .1; done
    if any_jobs; then
        rc=1
        printf 'A trial process group did not exit.\n' >&2
    fi
    if ((rc == 0)); then
        cd /
        rm -rf -- "$run" || exit 1
        printf 'Shared large-cache trial passed.\n'
    else
        printf 'Trial failed in %s. Evidence retained in %s\n' "$phase" "$run" >&2
    fi
    exit "$rc"
}
job_live() {
    kill -0 -- "$1" 2>/dev/null || kill -0 -- "-$1" 2>/dev/null
}
any_jobs() {
    local pid
    for pid in "${jobs[@]}"; do
        if job_live "$pid"; then return 0; fi
    done
    return 1
}
signal_job() {
    # The second form covers a child signaled before it has entered setsid.
    kill "-$1" -- "-$2" 2>/dev/null || kill "-$1" -- "$2" 2>/dev/null || :
}
start() {
    local tag=$1 cap=$2
    shift 2
    (ulimit -f "$cap"; exec setsid env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$run/home" \
        TMPDIR="$run/tmp" "$@") >"$run/$tag.stdout" 2>"$run/$tag.stderr" &
    jobs[$tag]=$!
}
finish() {
    local tag=$1 seconds=$2 pid deadline code=0
    pid=${jobs[$tag]}
    deadline=$((SECONDS + seconds))
    while kill -0 -- "$pid" 2>/dev/null; do
        ((SECONDS < deadline)) || fail "$tag exceeded its deadline"
        sleep .1
    done
    if kill -0 -- "-$pid" 2>/dev/null; then fail "$tag left a live process group"; fi
    unset 'jobs[$tag]'
    wait "$pid" || code=$?
    # A voter can re-raise the TERM we sent after completing its shutdown.
    case "${3:-normal}:$tag:$code" in
        *:*:0|TERM:voter-[123]:143) ;;
        *) fail "$tag exited with $code, see $tag.stderr" ;;
    esac
}
probe() {
    timeout -k 1 2 /bin/bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$1"
}
closed() {
    local details code=0
    details=$(probe "$1" 2>&1) || code=$?
    [[ $code == 1 && $details == *'Connection refused'* ]] || fail "loopback port $1 must be closed"
}
ready() {
    local tag=$1 port=$2 line deadline=$((SECONDS + 40))
    while ((SECONDS < deadline)); do
        kill -0 -- "${jobs[$tag]}" 2>/dev/null || fail "$tag exited during startup"
        if [[ -s "$run/$tag.stdout" ]] && IFS= read -r line <"$run/$tag.stdout"; then
            [[ $line == "127.0.0.1:$port" ]] || fail "$tag advertised unexpected readiness"
            if probe "$port" 2>/dev/null; then return; fi
        fi
        sleep .2
    done
    fail "$tag did not become ready"
}
stop() {
    local tag=$1 port=$2
    kill -0 -- "${jobs[$tag]}" 2>/dev/null || fail "$tag exited before shutdown"
    signal_job TERM "${jobs[$tag]}"
    finish "$tag" 40 TERM
    closed "$port"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP
cd "$run"
mkdir home tmp project spool-a spool-b
declare -a owner_ports=(19101 19102 19103)
voters=19201,19202,19203
endpoints=http://127.0.0.1:19201,http://127.0.0.1:19202,http://127.0.0.1:19203
peers=voter1=http://127.0.0.1:19301,voter2=http://127.0.0.1:19302,voter3=http://127.0.0.1:19303
owners=19101,19102,19103
router_a=19000
router_b=19001
config="$run/catalog"
artifact=bbb10cc5eeae8eb20b4cf6474af9a94c4c1304b87d17eb23a611960db85df43c
companion=3b37dfc249b1f6a13a981414097b13e374ab17df591eecb8f0b71d595e3dcfa5
for slot in a b; do spool_id[$slot]=$(stat -c '%d:%i' -- "spool-$slot"); done
for port in "$router_a" "$router_b" "${owner_ports[@]}" 19201 19202 19203 19301 19302 19303; do
    closed "$port"
done

short() {
    local tag=$1 seconds=$2
    shift 2
    start "$tag" 1024 "$@"
    finish "$tag" "$seconds"
}
short bazel-version 20 "$bazel" --version
short etcd-version 10 "$etcd" --version
short etcdctl-version 10 "$etcdctl" version
grep -Fxq 'bazel 7.6.1' bazel-version.stdout || fail 'expected Bazel 7.6.1'
grep -Fxq 'etcd Version: 3.7.5' etcd-version.stdout &&
    grep -Fxq 'etcdctl version: 3.7.5' etcdctl-version.stdout || fail 'expected etcd and etcdctl 3.7.5'

# The host compiler only builds the checked-in generator, never the service.
start generator 65536 "$rustc" --edition 2024 -C opt-level=2 "$fixture" -o "$run/project/artifactgen"
finish generator 60
printf 'workspace(name = "forge_large_team")\n' >project/WORKSPACE
cat >project/BUILD <<'BUILD'
genrule(
    name = "fixture",
    outs = ["artifact.bin", "companion.txt"],
    tools = [":artifactgen"],
    cmd = "$(execpath :artifactgen) $(@D)/artifact.bin $(@D)/companion.txt",
)
BUILD
printf '%s  artifact.bin\n%s  companion.txt\n' "$artifact" "$companion" >expected.sha256

if [[ -n $relay_path ]]; then
    mkdir deferred-gate
    cat >>project/BUILD <<'BUILD'

genrule(
    name = "pause",
    outs = ["ready"],
    tags = ["no-cache", "no-sandbox", "local"],
    cmd = """
      gate="$${FORGE_DEFERRED_GATE}"
      test -f "$$gate/hold" || exit 1
      : > "$$gate/entered"
      while [ -f "$$gate/hold" ]; do sleep .05; done
      printf 'ready\n' > "$@"
    """,
)

genrule(
    name = "consume",
    srcs = [":artifact.bin", ":companion.txt", ":pause"],
    outs = ["deferred.sha256"],
    tags = ["no-cache", "local"],
    cmd = """
      a="$(location :artifact.bin)"
      b="$(location :companion.txt)"
      test "$$(wc -c < "$$a")" -eq 134217728 || exit 1
      test "$$(wc -c < "$$b")" -eq 31 || exit 1
      test "$$b" = "$${a%/*}/companion.txt" || exit 1
      (cd "$${a%/*}" && sha256sum artifact.bin companion.txt) > "$@"
    """,
)
BUILD
fi

phase=voters
for slot in 1 2 3; do
    client=http://127.0.0.1:$((19200 + slot))
    peer=http://127.0.0.1:$((19300 + slot))
    start "voter-$slot" 131072 GOMAXPROCS=2 "$etcd" --name "voter$slot" --data-dir "$run/voter-$slot" \
        --listen-client-urls "$client" --advertise-client-urls "$client" \
        --listen-peer-urls "$peer" --initial-advertise-peer-urls "$peer" \
        --initial-cluster "$peers" --initial-cluster-token "${run##*/}" \
        --initial-cluster-state new --log-level warn --quota-backend-bytes 16777216 \
        --max-wals 2 --max-snapshots 2
done
deadline=$((SECONDS + 30))
until timeout -k 1 5 env -i PATH=/usr/bin:/bin HOME="$run/home" "$etcdctl" --endpoints="$endpoints" \
    --dial-timeout=1s --command-timeout=3s endpoint health >voters.health 2>&1; do
    ((SECONDS < deadline)) || fail 'three-voter health check expired'
    sleep .2
done

owner() {
    local slot=$1 tag=$2 existing=$3 port=$((19100 + $1))
    if [[ $existing == 0 ]]; then mkdir "owner-$slot"; fi
    start "$tag" 262144 TOKIO_WORKER_THREADS=2 FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 \
        FORGE_MAX_BYTES=201326592 FORGE_REQUIRE_EXISTING_STORE="$existing" "$service" "$run/owner-$slot" "$port"
    ready "$tag" "$port"
}
router() {
    local slot=$1 tag=$2 port=$3
    start "$tag" 262144 TOKIO_WORKER_THREADS=2 FORGE_MIRROR_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$run/spool-$slot" \
        "$service" quorum-router "$config" "$port"
    ready "$tag" "$port"
}
operator() {
    local tag=$1
    shift
    short "$tag" 25 TOKIO_WORKER_THREADS=2 FORGE_MIRROR_ACKS=2 "$service" "$@"
}
health() {
    local label=$1
    operator "$label" quorum-health "$config"
    short "$label-audit" 10 "$auditor" large-health "$label.stdout"
}
audit() {
    local label=$1 expected=$2
    operator "$label-status" quorum-status "$config"
    operator "$label-receipts" quorum-inventory "$config" receipts 16 -
    operator "$label-actions" quorum-inventory "$config" actions 16 -
    short "$label-audit" 10 "$auditor" large-action "$expected" "$label-status.stdout" \
        "$label-receipts.stdout" "$label-actions.stdout"
    mv -- "$label-audit.stdout" "$label.catalog"
    if [ "$expected" = seeded ] && [ "$label" != cold ]; then
        cmp -s cold.catalog "$label.catalog" || fail "$label changed the immutable receipts or action"
    fi
}
check_spools() {
    local slot path entry
    for slot in a b; do
        path="spool-$slot"
        [[ -d $path && ! -L $path && $(stat -c '%d:%i' -- "$path") == "${spool_id[$slot]}" ]] ||
            fail "spool $slot changed"
        entry=$(find "$path" -mindepth 1 -maxdepth 1 -print -quit)
        [[ -z $entry ]] || fail "spool $slot contains a named entry"
    done
}
start_build() {
    local label=$1 port=$2 uploads=$3 base="$run/$1-base" download=$4 target=$5 parallel=$6
    local -a action_env=()
    if [[ -n $relay_path ]]; then
        # Preserve the cold producer's action key in the deferred build.
        action_env=(--action_env=FORGE_DEFERRED_GATE="$run/deferred-gate")
    fi
    phase=$label
    [[ ! -e $base && ! -L $base ]] || fail "$label would reuse an output base"
    cd project
    start "$label" 262144 "$bazel" --ignore_all_rc_files --batch --host_jvm_args=-Xmx512m \
        --output_user_root="$run/bazel-user" --output_base="$base" build \
        --noenable_bzlmod --repository_disable_download --jobs="$parallel" --noshow_progress --color=no \
        --remote_cache="grpc://127.0.0.1:$port" "$uploads" --noremote_cache_compression \
        --noexperimental_remote_cache_async --remote_download_outputs="$download" \
        "${action_env[@]}" --execution_log_json_file="$run/$label.json" "$target"
    cd "$run"
}
finish_build() {
    local label=$1
    finish "$label" "$2"
    # Only grep's no-match status proves that both logs were inspected.
    local grep_status=0
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)' \
        "$run/$label.stdout" "$run/$label.stderr" || grep_status=$?
    case $grep_status in
        1) ;;
        0) fail "$label Bazel reported a cache or build error" ;;
        *) fail "$label Bazel log inspection failed" ;;
    esac
}

build() {
    local label=$1 base="$run/$1-base" out sibling
    start_build "$@" all //:fixture 1
    finish_build "$label" 300
    out=$(realpath -e -- project/bazel-bin/artifact.bin)
    sibling=$(realpath -e -- project/bazel-bin/companion.txt)
    [[ $out == "$base/"* && $sibling == "${out%/*}/companion.txt" ]] ||
        fail "$label did not materialize both files in its fresh base"
    [[ $(stat -c %s -- "$out") == 134217728 && $(stat -c %s -- "$sibling") == 31 ]] ||
        fail "$label materialized wrong lengths"
    (cd "${out%/*}" && sha256sum -c "$run/expected.sha256") >"$label.digests" ||
        fail "$label materialized wrong bytes"
    check_spools
}
hit() {
    local label=$1 records=${3:-1} local_actions=${4:-0}
    short "$label-explain" 15 "$service" explain cold.json "$label.json"
    grep -Eq "^Records before/after: 1/$records " "$label-explain.stdout" &&
        grep -Fxq 'Before outcomes | remote hits: 0 | disk hits: 0 | local executions: 1 | remote executions: 0 | unknown outcomes: 0' "$label-explain.stdout" &&
        grep -Fxq "After outcomes | remote hits: 1 | disk hits: 0 | local executions: $local_actions | remote executions: 0 | unknown outcomes: 0" "$label-explain.stdout" ||
        fail "$label did not record the expected action outcomes"
    printf '%s via router port %s verified both outputs and one remote action hit\n' "$label" "$2"
}

wait_deferred() {
    local deadline=$((SECONDS + 90)) marker absent_marker
    while :; do
        absent_marker=
        for marker in "$@"; do
            if [[ ! -f $marker ]]; then absent_marker=$marker; break; fi
        done
        [[ -n $absent_marker ]] || return 0
        kill -0 -- "${jobs[deferred-relay]}" 2>/dev/null || fail 'deferred relay exited early'
        if [[ -n ${jobs[missing-owner]:-} ]]; then
            kill -0 -- "${jobs[missing-owner]}" 2>/dev/null || fail 'deferred Bazel build exited early'
        fi
        ((SECONDS < deadline)) || fail "deferred evidence timed out at $absent_marker"
        sleep .05
    done
}

deferred_build() {
    local gate="$run/deferred-gate" port manifest
    : >"$gate/hold"
    start deferred-relay 1024 FORGE_DEFERRED_GATE="$gate" FORGE_DEFERRED_ROUTER="$router_a" \
        "$relay_path" --exact deferred::large_team_relay --ignored --nocapture
    wait_deferred "$gate/port"
    read -r port <"$gate/port"
    [[ $port =~ ^[1-9][0-9]{0,4}$ ]] && ((port <= 65535)) || fail 'invalid deferred relay port'
    start_build missing-owner "$port" --noremote_upload_local_results minimal //:consume 2
    wait_deferred "$gate/hit" "$gate/entered"
    stop owner-1 19101
    : >"$gate/owner-stopped"
    wait_deferred "$gate/released"
    rm -- "$gate/hold"

    finish_build missing-owner 120
    : >"$gate/finished"
    finish deferred-relay 10
    grep -Fxq 'Verified both deferred CAS read requests after owner shutdown.' deferred-relay.stdout ||
        fail 'missing deferred relay verdict'
    manifest=$(realpath -e -- project/bazel-bin/deferred.sha256)
    [[ $manifest == "$run/missing-owner-base/"* ]] || fail 'deferred consumer reused an output base'
    cmp -s expected.sha256 "$manifest" || fail 'deferred consumer read wrong output bytes'
    hit missing-owner "$router_a" 3 2
    check_spools
}

phase=enrollment
for slot in 1 2 3; do owner "$slot" "owner-$slot" 0; done
operator enroll quorum-init-large "$config" "$voters" "$owners"
sha256sum "$config" >bootstrap.sha256
router a router-a "$router_a"
router b router-b "$router_b"
health fresh-health
audit initial empty
build cold "$router_a" --remote_upload_local_results
audit cold seeded
build cross-port "$router_b" --noremote_upload_local_results
hit cross-port "$router_b"
audit cross-port seeded

phase=owner-loss
if [[ -n $relay_path ]]; then
    deferred_build
else
    stop owner-1 19101
    build missing-owner "$router_a" --noremote_upload_local_results
    hit missing-owner "$router_a"
fi
closed 19101
audit missing-owner seeded

# Rejoin the original slot while the same routers and other owners are still
# running. The full strict reopen below remains an independent phase.
if [[ -n $relay_path ]]; then
    phase=owner-rejoin
    owner 1 owner-1 1
    health rejoined-health
    audit rejoined seeded
    build rejoined-hit "$router_a" --noremote_upload_local_results
    hit rejoined-hit "$router_a"
    audit after-rejoined seeded
fi

phase=reopen
stop router-a "$router_a"
stop router-b "$router_b"
if [[ -n $relay_path ]]; then stop owner-1 19101; fi
stop owner-2 19102
stop owner-3 19103
check_spools
sha256sum -c bootstrap.sha256
for slot in 1 2 3; do owner "$slot" "reopened-owner-$slot" 1; done
router a reopened-a "$router_a"
router b reopened-b "$router_b"
health reopened-health
audit before-reopened seeded
build reopened-a-hit "$router_a" --noremote_upload_local_results
hit reopened-a-hit "$router_a"
build reopened-b-hit "$router_b" --noremote_upload_local_results
hit reopened-b-hit "$router_b"
audit final seeded
sha256sum -c bootstrap.sha256
printf 'Verified catalog rows after strict reopen\n'
cat final.catalog
phase=shutdown
stop reopened-a "$router_a"
stop reopened-b "$router_b"
for slot in 1 2 3; do stop "reopened-owner-$slot" "$((19100 + slot))"; done
for slot in 1 2 3; do
    stop "voter-$slot" "$((19200 + slot))"
    closed "$((19300 + slot))"
done
check_spools
