#!/bin/sh
# Run only in a disposable Linux BusyBox guest with an empty mounted /data.
# The host launcher must enforce its own deadline (at most 900 seconds) and
# reap the guest. Preserve /data and the console on both success and failure.
set -efu
umask 077
export LC_ALL=C TMPDIR=/data PATH=/bin:/sbin:/usr/bin:/usr/sbin

fail() { printf 'QUORUM_GROWTH_FAIL %s\n' "$*" >&2; exit 1; }

[ "$#" -eq 0 ] || fail 'run.sh takes no arguments'
[ -r /proc/uptime ] || fail 'expected Linux procfs'
awk '$2 == "/data" {
         seen++
         if ($4 ~ /(^|,)rw(,|$)/) writable++
     }
     END { exit !(seen == 1 && writable == 1) }' /proc/mounts ||
    fail 'expected a dedicated writable /data mount'
(
    set +f
    for path in /data/* /data/.[!.]* /data/..?*; do
        if [ "$path" = /data/lost+found ]; then
            [ -d "$path" ] && [ ! -L "$path" ] || exit 1
            for entry in "$path"/* "$path"/.[!.]* "$path"/..?*; do
                [ ! -e "$entry" ] && [ ! -L "$entry" ] || exit 1
            done
            continue
        fi
        [ ! -e "$path" ] && [ ! -L "$path" ] || exit 1
    done
) || fail 'expected an empty disposable /data'
for binary in forge-service etcd etcdctl quorum-growth-probe; do
    [ -f "/host/$binary" ] && [ -x "/host/$binary" ] || fail "missing /host/$binary"
done

out=/data/evidence
jobs=$out/jobs
mkdir "$out" "$jobs"
config=/data/quorum.conf
router_a=19000 router_b=19001
voters=19201,19202,19203
source_triple=19101,19102,19103
target_triple=19104,19105,19106
other_triple=19105,19104,19106
endpoints=http://127.0.0.1:19201,http://127.0.0.1:19202,http://127.0.0.1:19203
peer_roster=voter1=http://127.0.0.1:19301,voter2=http://127.0.0.1:19302,voter3=http://127.0.0.1:19303

uptime() { IFS=' ' read -r up _ </proc/uptime && printf '%s\n' "$up"; }
seconds() { up=$(uptime) && printf '%s\n' "${up%%.*}"; }
started=$(seconds) || fail 'cannot read guest clock'
deadline=$((started + 780))

mark() {
    stamp=$(uptime) || fail 'cannot read guest clock'
    printf '%s %s\n' "$stamp" "$*" >>"$out/timeline"
    printf 'QUORUM_GROWTH %s %s\n' "$stamp" "$*"
}

# Like the quorum router fixture, check pid, parent pid and birth time before
# signalling a child. A stopped process can still have a /proc entry.
child_start() {
    case "$1" in ''|*[!0-9]*) return 1;; esac
    { IFS= read -r stat <"/proc/$1/stat"; } 2>/dev/null || return 1
    [ "${stat%% *}" = "$1" ] || return 1
    set -- ${stat##*) }
    [ "$#" -ge 20 ] && [ "$2" = "$$" ] || return 1
    state=$1 birth=${20}
    case "$birth" in ''|*[!0-9]*) return 1;; esac
}

live() {
    [ "$2" != - ] && child_start "$1" && [ "$birth" = "$2" ] || return 1
    case "$state" in Z|X|x) return 1;; esac
}

register() {
    job_birth=-
    if child_start "$2"; then job_birth=$birth; fi
    printf '%s %s\n' "$2" "$job_birth" >"$jobs/$1"
}

running() {
    IFS=' ' read -r running_pid running_birth <"$jobs/$1" || return 1
    live "$running_pid" "$running_birth"
}

await_exit() {
    IFS=' ' read -r wait_pid wait_birth <"$jobs/$1" || return 1
    wait_end=$(seconds) || return 1
    wait_end=$((wait_end + $2))
    while live "$wait_pid" "$wait_birth"; do
        wait_now=$(seconds) || return 1
        [ "$wait_now" -lt "$deadline" ] && [ "$wait_now" -lt "$wait_end" ] || return 1
        sleep .05
    done
    # Refuse an unknown process identity while still allowing a saved child
    # status for a process that exited before registration could run.
    if child_start "$wait_pid"; then
        [ "$birth" = "$wait_birth" ] || return 1
    fi
    waited=0
    wait "$wait_pid" 2>/dev/null || waited=$?
    rm "$jobs/$1"
}

cleanup() {
    result=$?
    trap - EXIT
    trap '' HUP INT TERM
    set +f
    for job in "$jobs"/*; do
        [ -f "$job" ] || continue
        IFS=' ' read -r cleanup_pid cleanup_birth <"$job" || { result=1; continue; }
        if live "$cleanup_pid" "$cleanup_birth"; then
            kill -KILL "$cleanup_pid" 2>/dev/null || :
        fi
    done
    # A separate cleanup allowance applies even when the run deadline passed.
    cleanup_now=$(seconds) || cleanup_now=$deadline
    deadline=$((cleanup_now + 8))
    for job in "$jobs"/*; do
        [ -f "$job" ] || continue
        await_exit "${job##*/}" 5 || result=1
    done
    for fifo in "$out"/*.pipe; do
        [ -p "$fifo" ] || continue
        rm "$fifo" || result=1
    done
    if [ "$result" != 0 ]; then
        printf 'Evidence retained at %s\n' "$out" >&2
    fi
    exit "$result"
}

trap cleanup EXIT
trap 'fail "received a termination signal"' HUP INT TERM

# Cap captured logs by draining through a pipe. RLIMIT_FSIZE would also cap
# etcd WAL and owner segment files and would change the workload.
launch() {
    launch_name=$1 launch_cap=$2
    shift 2
    [ ! -e "$jobs/$launch_name" ] || fail "duplicate job $launch_name"
    mkfifo "$out/$launch_name.out.pipe" "$out/$launch_name.err.pipe"
    interrupted=0
    trap 'interrupted=1' HUP INT TERM
    (
        head -c "$((launch_cap + 1))" >"$out/$launch_name.out"
        exec cat >/dev/null
    ) <"$out/$launch_name.out.pipe" &
    register "$launch_name.out-reader" "$!"
    (
        head -c 16385 >"$out/$launch_name.err"
        exec cat >/dev/null
    ) <"$out/$launch_name.err.pipe" &
    register "$launch_name.err-reader" "$!"
    env -i LC_ALL=C TMPDIR="$TMPDIR" PATH="$PATH" "$@" \
        >"$out/$launch_name.out.pipe" 2>"$out/$launch_name.err.pipe" &
    register "$launch_name" "$!"
    trap 'fail "received a termination signal"' HUP INT TERM
    [ "$interrupted" -eq 0 ] || fail 'interrupted during child registration'
}

collect() {
    collect_name=$1
    await_exit "$collect_name" "$2" || fail "deadline waiting for $collect_name"
    collected=$waited
    for stream in out err; do
        await_exit "$collect_name.$stream-reader" 3 ||
            fail "deadline draining $collect_name $stream"
        [ "$waited" -eq 0 ] || fail "failed to drain $collect_name $stream"
        rm "$out/$collect_name.$stream.pipe"
    done
    [ "$(wc -c <"$out/$collect_name.out")" -le "$3" ] &&
        [ "$(wc -c <"$out/$collect_name.err")" -le 16384 ] ||
        fail "capture limit exceeded for $collect_name"
}

complete() {
    collect "$1" "$2" "$3"
    [ "$collected" -eq 0 ] || fail "$1 exited $collected"
}

refusal() {
    launch "$1" 4096 /host/forge-service quorum-grow "$config" 1 "$2" "$3"
    collect "$1" 15 4096
    [ "$collected" -eq 1 ] && [ ! -s "$out/$1.out" ] && [ -s "$out/$1.err" ] ||
        fail "expected a clean refusal for $1 (status $collected)"
}

listener() {
    listen_end=$(seconds)
    listen_end=$((listen_end + 18))
    while running "$1"; do
        if grep -Fxq "127.0.0.1:$2" "$out/$1.out" && running "$1"; then
            return
        fi
        now=$(seconds)
        [ "$now" -lt "$listen_end" ] && [ "$now" -lt "$deadline" ] || break
        sleep .05
    done
    fail "$1 failed to listen on 127.0.0.1:$2"
}

stop_server() {
    running "$1" || fail "$1 exited before the requested stop"
    kill "-$2" "$running_pid" || fail "cannot send $2 to $1"
    collect "$1" 18 16384
    [ "$collected" -eq "$3" ] || fail "$1 exit $collected after $2"
    mark "stopped role=$1 signal=$2 status=$collected"
}

start_voters() {
    for slot in 1 2 3; do
        client=http://127.0.0.1:$((19200 + slot))
        peer=http://127.0.0.1:$((19300 + slot))
        launch "voter-$slot" 16384 /host/etcd \
            --name "voter$slot" --data-dir "/data/voter-$slot" \
            --listen-client-urls "$client" --advertise-client-urls "$client" \
            --listen-peer-urls "$peer" --initial-advertise-peer-urls "$peer" \
            --initial-cluster "$peer_roster" --initial-cluster-token forge-quorum-growth-v1 \
            --initial-cluster-state new --log-level warn --quota-backend-bytes 16777216 \
            --max-wals 2 --max-snapshots 2
    done
    attempt=0
    while :; do
        for slot in 1 2 3; do running "voter-$slot" || fail "voter $slot exited"; done
        attempt=$((attempt + 1))
        launch "voter-health-$attempt" 4096 /host/etcdctl --endpoints="$endpoints" \
            --dial-timeout=1s --command-timeout=2s endpoint health
        collect "voter-health-$attempt" 4 4096
        [ "$collected" -ne 0 ] || break
        [ "$attempt" -lt 8 ] || fail 'three voters did not become healthy'
        sleep .2
    done
    mark 'voters_ready count=3'
}

start_owners() {
    for slot in 1 2 3 4 5 6; do
        mkdir "/data/owner-$slot"
        port=$((19100 + slot))
        launch "owner-$slot" 16384 env FORGE_PREFILL_SOURCE=1 FORGE_MAX_BYTES=67108864 \
            FORGE_MAX_OBJECTS=1024 FORGE_MAX_PARTS=4096 \
            /host/forge-service "/data/owner-$slot" "$port"
        listener "owner-$slot" "$port"
    done
    mark 'owners_ready count=6'
}

start_router() {
    launch "$1" 16384 /host/forge-service quorum-router "$config" "$2"
    listener "$1" "$2"
    mark "router_ready role=$1 port=$2"
}

probe() {
    launch "$1" 131072 /host/quorum-growth-probe "$2" "$router_a" "$router_b" "$3" "$4"
    complete "$1" 120 131072
    probe_receipt "$out/$1.out" "$2" "$3" "$4"
    mv "$out/$1.out" "$out/$1.jsonl"
    mark "probe_complete role=$1 mode=$2 first=$3 count=$4"
}

probe_receipt() {
    rows=1 routes=2
    if [ "$2" = traffic ]; then rows=$((2 * $4 + 1)); routes=1; fi
    [ "$(line_count "$1")" -eq "$rows" ] || fail "wrong number of probe rows in $1"
    tail -n 1 "$1" | grep -F '"schema":"forge-quorum-growth-probe-v1"' |
        grep -F '"event":"summary"' | grep -F '"passed":true' |
        grep -F "\"mode\":\"$2\"" | grep -E "\"first\":$3[,}]" |
        grep -E "\"count\":$4[,}]" | grep -E "\"verified_items\":$4[,}]" |
        grep -E "\"verified_routes\":$((routes * $4))[,}]" |
        grep -E "\"verified_bytes\":$((routes * $4 * 131072))[,}]" >/dev/null ||
        fail "missing or inconsistent probe summary in $1"
}

line_count() {
    lines=$(wc -l <"$1") || return 1
    printf '%s\n' "$((lines + 0))"
}

# The trusted probe flushes begin before dispatch and verified after both
# acknowledgements and exact opposite-router reads. The offline Rust audit
# checks the full JSONL. This gate selects one causal witness for the runner.
witness_after() {
    awk -v fence="$2" -v first="$3" -v last="$4" '
        NR > fence && /"schema":"forge-quorum-growth-probe-v1"/ && /}$/ {
            if (!match($0, /"id":[0-9]+[,}]/)) next
            id = substr($0, RSTART + 5, RLENGTH - 6) + 0
            if (id < first || id > last) next
            if ($0 ~ /"event":"traffic_begin"/) began[id] = 1
            if ($0 ~ /"event":"traffic_verified"/ && began[id]) {
                print id
                found = 1
                exit
            }
        }
        END { exit !found }' "$1"
}

start_voters
start_owners
launch init 4096 /host/forge-service quorum-init "$config" "$voters" "$source_triple"
complete init 30 4096
start_router router-a-initial "$router_a"
start_router router-b-initial "$router_b"
probe seed seed 0 160
probe verify-seed verify 0 160

launch prepare 4096 /host/forge-service quorum-prepare "$config" 1 1 "$target_triple"
complete prepare 30 4096
mark 'prepared generation=1 weight=1'
stop_server router-a-initial KILL 137
start_router router-a-pending "$router_a"
probe verify-pending verify 0 160

launch traffic 131072 /host/quorum-growth-probe traffic "$router_a" "$router_b" 160 95
preflight_end=$(seconds)
preflight_end=$((preflight_end + 30))
until grep -q '"event":"traffic_begin"' "$out/traffic.out"; do
    running traffic || fail 'traffic exited before its first operation'
    [ "$(seconds)" -lt "$preflight_end" ] || fail 'traffic preflight deadline'
    sleep .05
done
launch grow 16384 env FORGE_PREFILL_MIB_PER_SECOND=4 /host/forge-service \
    quorum-grow "$config" 1 1 "$target_triple"
running grow || fail 'growth exited before the overlap fence'
grow_fence=$(line_count "$out/traffic.out")
mark "growth_started traffic_fence=$grow_fence"
witness_end=$(seconds)
witness_end=$((witness_end + 30))
while running grow; do
    if overlap=$(witness_after "$out/traffic.out" "$grow_fence" 160 254) && running grow; then
        mark "growth_overlap id=$overlap"
        break
    fi
    running traffic || fail 'traffic exited before proving overlap'
    [ "$(seconds)" -lt "$witness_end" ] || fail 'foreground overlap deadline'
    sleep .05
done
[ -n "${overlap:-}" ] && grep -q ' growth_overlap id=' "$out/timeline" ||
    fail 'no complete foreground operation observed while growth was running'
complete grow 120 16384
grow_success_fence=$(line_count "$out/traffic.out")
mark "growth_committed traffic_fence=$grow_success_fence"

# Keep one fresh ID for the post-commit witness even if all overlap writes
# finished before the growth command returned.
probe after traffic 255 1
after_id=$(witness_after "$out/after.jsonl" 0 255 255) || fail 'missing the post-growth operation'
mark "growth_after id=$after_id"
complete traffic 120 131072
probe_receipt "$out/traffic.out" traffic 160 95
mv "$out/traffic.out" "$out/traffic.jsonl"
mark 'probe_complete role=traffic mode=traffic first=160 count=95'
probe verify-live verify 0 256

stop_server router-a-pending KILL 137
stop_server router-b-initial KILL 137
start_router router-a-reopen "$router_a"
start_router router-b-reopen "$router_b"
probe verify-restart verify 0 256

launch repeat 4096 /host/forge-service quorum-grow "$config" 1 1 "$target_triple"
complete repeat 30 4096
refusal wrong-triple 1 "$other_triple"
refusal wrong-weight 2 "$target_triple"
probe verify-final verify 0 256

stop_server router-a-reopen TERM 0
stop_server router-b-reopen TERM 0
for slot in 1 2 3 4 5 6; do stop_server "owner-$slot" TERM 0; done
for slot in 1 2 3; do
    running "voter-$slot" || fail "voter $slot exited before shutdown"
    kill -TERM "$running_pid"
done
for slot in 1 2 3; do
    collect "voter-$slot" 18 16384
    case "$collected" in 0|143) ;; *) fail "voter $slot exit $collected after TERM";; esac
    mark "stopped role=voter-$slot signal=TERM status=$collected"
done
mark 'complete seeds=160 traffic=96 verified=256'
