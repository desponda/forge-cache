#!/bin/sh
# Run only in a disposable Linux BusyBox guest with an empty mounted /data.
# The host launcher must enforce its own deadline (at most 900 seconds) and
# reap the guest. Preserve /data and the console on both success and failure.
uptime() { IFS=' ' read -r up _ </proc/uptime && printf '%s\n' "$up"; }
seconds() { up=$(uptime) && printf '%s\n' "${up%%.*}"; }
growth_start() {
    started=$(seconds) || fail 'cannot read guest clock'
    deadline=$((started + $1))
    trap cleanup EXIT
    trap 'fail "received a termination signal"' HUP INT TERM
}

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

# The disk-backed pool must use bounded FIFO capture. A regular log's
# RLIMIT_FSIZE would also cap every worker's temporary blob files.
live_log() {
    case "$1" in
        router-pool) [ "${growth_pool_spool:-0}" = 0 ] ;;
        relay|large-live-stream|large-live-repair) [ "${growth_live_relay:-0}" = 1 ] ;;
        *) return 1 ;;
    esac
}

growth_failed_job() { fail "$1 exited $2"; }

# Cap captured logs by draining through a pipe. RLIMIT_FSIZE would also cap
# etcd WAL and owner segment files and would change the workload.
launch() {
    launch_name=$1 launch_cap=$2
    shift 2
    # Translate the pinned first argument only; owner and router scripts
    # without a private executable directory keep the stock command path.
    if [ -n "${growth_tools:-}" ]; then
        case "$1" in
            /host/forge-service|/host/quorum-growth-probe|/host/etcdctl|/host/client|/host/relay)
                executable=$growth_tools/${1##*/}
                shift
                set -- "$executable" "$@"
                ;;
        esac
    fi
    # Only catalog participants use opt-in two-ack policy.
    if [ "$repair" = 1 ] && { [ "$1" = /host/forge-service ] || [ "$1" = "${growth_tools:-/host}/forge-service" ]; }; then
        case "$2" in quorum-*|guest-quorum-*) set -- env FORGE_MIRROR_ACKS=2 "$@" ;; esac
    fi
    [ ! -e "$jobs/$launch_name" ] || fail "duplicate job $launch_name"
    interrupted=0
    trap 'interrupted=1' HUP INT TERM
    if live_log "$launch_name"; then
        # The supervisor writes best-effort, nonblocking diagnostics. A
        # pipe can lose a worker-ready line before the capture reader
        # drains it. The held client and relay need their first receipts
        # visible before the host can release them. The bounded pipe's
        # reader can buffer those lines until EOF. Only use file limits
        # for roles that write no other data here.
        (
            # BusyBox ash counts 512-byte blocks. Use the same byte
            # budget that collect enforces for this job's stdout.
            ulimit -f "$(((launch_cap + 511) / 512))" || exit 1
            exec env -i LC_ALL=C TMPDIR="$TMPDIR" PATH="$PATH" "$@"
        ) >"$out/$launch_name.out" 2>"$out/$launch_name.err" &
    else
        mkfifo "$out/$launch_name.out.pipe" "$out/$launch_name.err.pipe"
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
    fi
    register "$launch_name" "$!"
    trap 'fail "received a termination signal"' HUP INT TERM
    [ "$interrupted" -eq 0 ] || fail 'interrupted during child registration'
}

collect() {
    collect_name=$1
    await_exit "$collect_name" "$2" || fail "deadline waiting for $collect_name"
    collected=$waited
    if ! live_log "$collect_name"; then
        for stream in out err; do
            await_exit "$collect_name.$stream-reader" 3 ||
                fail "deadline draining $collect_name $stream"
            [ "$waited" -eq 0 ] || fail "failed to drain $collect_name $stream"
            rm "$out/$collect_name.$stream.pipe"
        done
    fi
    [ "$(wc -c <"$out/$collect_name.out")" -le "$3" ] &&
        [ "$(wc -c <"$out/$collect_name.err")" -le 16384 ] ||
        fail "capture limit exceeded for $collect_name"
}

complete() {
    collect "$1" "$2" "$3"
    [ "$collected" -eq 0 ] || growth_failed_job "$1" "$collected"
}

refusal() {
    launch "$1" 4096 /host/forge-service "${prefix}"quorum-grow "$config" 1 "$2" "$3"
    collect "$1" 15 4096
    [ "$collected" -eq 1 ] && [ ! -s "$out/$1.out" ] && [ -s "$out/$1.err" ] ||
        fail "expected a clean refusal for $1 (status $collected)"
}

listener() {
    listen_end=$(seconds)
    listen_end=$((listen_end + ${3:-18}))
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
    collect "$1" "${4:-18}" "${5:-16384}"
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
    launch "$1" 16384 /host/forge-service "${prefix}"quorum-router "$config" "$2"
    listener "$1" "$2"
    mark "router_ready role=$1 port=$2"
}

probe() {
    if [ "$pooled" = 1 ]; then
        launch "$1" 131072 /host/quorum-growth-probe guest-pool "$2" "$3" "$4"
    else
        launch "$1" 131072 /host/quorum-growth-probe "$2" "$router_a" "$router_b" "$3" "$4"
    fi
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

snapshot_config() {
    launch "$1" 8192 /host/etcdctl --endpoints="http://$first_voter:19201" \
        --dial-timeout=1s --command-timeout=3s --write-out=json \
        get /forge/v1/config --consistency=l --limit=2
    complete "$1" 5 8192
    config_row=$(awk '
        NR == 1 && /"count":[[:space:]]*1[,}]/ && !/"more":[[:space:]]*true/ {
            pattern = "\"value\"[[:space:]]*:[[:space:]]*\"[A-Za-z0-9+/=]+\""
            if (!match($0, pattern)) next
            field = substr($0, RSTART, RLENGTH)
            if (substr($0, RSTART + RLENGTH) ~ pattern) next
            sub(/^[^:]*:[[:space:]]*"/, "", field)
            sub(/"$/, "", field)
            value = field
            pattern = "\"mod_revision\"[[:space:]]*:[[:space:]]*[1-9][0-9]*[,}]"
            if (!match($0, pattern)) next
            field = substr($0, RSTART, RLENGTH)
            if (substr($0, RSTART + RLENGTH) ~ pattern) next
            sub(/^[^:]*:[[:space:]]*/, "", field)
            sub(/[,}]$/, "", field)
            if (length(field) <= 15) revision = field
        }
        END { if (NR != 1 || value == "" || revision == "") exit 1; print value, revision }
    ' "$out/$1.out") || fail "expected one linearizable CONFIG row at $1"
    printf '%s' "${config_row% *}" | base64 -d >"$out/$1.bin" ||
        fail "invalid CONFIG value at $1"
    [ -s "$out/$1.bin" ] && [ "$(wc -c <"$out/$1.bin")" -le 4096 ] ||
        fail "invalid CONFIG size at $1"
    printf '%s\n' "${config_row##* }" >"$out/$1.revision"
}

# Canonical v1 bootstrap and one-append route records. Positions below are
# zero-based bytes. Check the outer seal and base fingerprint before accepting
# placement-order pins. The independent auditor can replay the nested maps.
record_hex() {
    od -An -v -tx1 "$1" | tr -d ' \n'
}

check_seal() {
    body_hash=$(head -c "$2" "$1" | sha256sum) || fail "cannot hash $1"
    [ "${body_hash%% *}" = "$3" ] || fail "invalid CONFIG checksum at $1"
}

bootstrap_pins() {
    [ -f "$config" ] && [ ! -L "$config" ] && [ "$(wc -c <"$config")" -eq 205 ] ||
        fail 'invalid initial CONFIG size'
    bootstrap_hex=$(record_hex "$config") || fail 'cannot read bootstrap config'
    printf '%s\n' "$bootstrap_hex" | awk -v magic="$magic" '
        function at(off, len) { return substr($0, 2 * off + 1, 2 * len) }
        length($0) == 410 && at(0, 24) == magic &&
        at(32, 8) == "0100000000000000" && at(70, 1) == "01" &&
        at(71, 2) == "9d4a" && at(105, 2) == "9e4a" && at(139, 2) == "9f4a" {
            printf "\"%s\",\"%s\",\"%s\"\n", at(73, 32), at(107, 32), at(141, 32)
            print at(173, 32)
            valid = 1
        }
        END { exit !valid }
    ' >"$out/bootstrap.pins" || fail 'invalid initial CONFIG envelope'
    check_seal "$config" 173 "$(tail -n 1 "$out/bootstrap.pins")"
    base=$(sha256sum "$config") || fail 'cannot hash bootstrap CONFIG'
    base=${base%% *}
}

route_pins() {
    route_hex=$(record_hex "$out/$1.bin") || fail "cannot read CONFIG at $1"
    printf '%s\n' "$route_hex" | awk -v phase="$2" -v base="$base" -v aborts="$abort_count" '
        function at(off, len) { return substr($0, 2 * off + 1, 2 * len) }
        {
            if (at(0, 24) != "666f7267652d636174616c6f672d726f757465732d763100" || at(24, 32) != base)
                exit 1
            if (at(60, 8) != aborts) exit 1
            if (phase == "pending") {
                if (length($0) != 1022 || at(56, 4) != "99000201" ||
                    at(68, 17) != "666f7267652d6d656d626572732d763100" || at(85, 8) != "0100000000000000")
                    exit 1
                start = 221
                if (at(93, 96) != at(start + 34, 96)) exit 1
            } else {
                if (phase != "committed" || length($0) != 716 || at(56, 4) != "02010000")
                    exit 1
                start = 68
            }
            if (at(start, 17) != "666f7267652d6d656d626572732d763200" ||
                at(start + 17, 8) != "0200000000000000" || at(start + 25, 1) != "01" ||
                at(start + 26, 8) != "a04aa14aa24a0100")
                exit 1
            for (i = 0; i < 6; i++) {
                pin = at(start + 34 + i * 32, 32)
                if (pin !~ /[1-9a-f]/ || seen[pin]++) exit 1
                printf "\"%s\"%s", pin, (i % 3 == 2 ? "\n" : ",")
            }
            print at(length($0) / 2 - 32, 32)
            valid = 1
        }
        END { exit !valid }
    ' >"$out/$1.pins" || fail "bad $2 placement or pin roster at $1"
    case "$2" in pending) body=479;; committed) body=326;; esac
    check_seal "$out/$1.bin" "$body" "$(tail -n 1 "$out/$1.pins")"
    [ "$(head -n 1 "$out/$1.pins")" = "$(head -n 1 "$out/bootstrap.pins")" ] ||
        fail "original owner pins changed at $1"
}

launch_direct() {
    if [ "$remote" = 1 ]; then
        launch "$1" 4096 /host/quorum-growth-probe guest-direct 1 "$2" "$3"
    else
        launch "$1" 4096 /host/quorum-growth-probe direct "$source_triple" "$target_triple" 1 "$2" "$3"
    fi
}

direct_probe() {
    launch_direct "$1" "$2" "$3"
    complete "$1" 120 4096
    direct_receipt "$1" "$2" "$3" "$4" route-committed
    mv "$out/$1.out" "$out/$1.jsonl"
    mark "direct_complete role=$1 first=$2 count=$3 moved=$4 copies=$((3 * $3))"
}

direct_receipt() {
    [ "$(line_count "$out/$1.out")" -eq 1 ] || fail "expected one direct receipt for $1"
    old_ids=$(sed -n '1p' "$out/$5.pins")
    new_ids=$(sed -n '2p' "$out/$5.pins")
    grep -F '"schema":"forge-quorum-growth-probe-v1"' "$out/$1.out" |
        grep -F '"event":"summary"' | grep -F "\"mode\":\"${prefix}direct\"" | grep -F '"passed":true' |
        grep -F "\"old_ports\":[$source_triple]" | grep -F "\"new_ports\":[$target_triple]" |
        grep -F "\"old_owner_ids\":[$old_ids]" | grep -F "\"new_owner_ids\":[$new_ids]" |
        grep -E '"weight":1[,}]' |
        grep -E "\"first\":$2[,}]" | grep -E "\"last\":$(($2 + $3 - 1))[,}]" |
        grep -E "\"count\":$3[,}]" | grep -E "\"verified_items\":$3[,}]" |
        grep -E "\"moved_items\":$4[,}]" | grep -E "\"verified_copies\":$((3 * $3))[,}]" |
        grep -E "\"verified_bytes\":$((3 * $3 * 131072))[,}]" >/dev/null ||
        fail "direct receipt disagrees with CONFIG pins or expected coverage for $1"
}

require_pending() {
    cmp -s "$out/route-pending.bin" "$out/$1.bin" &&
        cmp -s "$out/route-pending.revision" "$out/$1.revision" ||
        fail "expected the original pending placement at $1"
}

require_absent() {
    [ "$collected" -eq 1 ] && [ ! -s "$out/$1.out" ] &&
        grep -Eq "^direct ID $2 group 1: owner 1910[456] BatchReadBlobs item status 5: " "$out/$1.err" ||
        fail "expected an incomplete target triple at $1"
}

observe_copy() {
    # IDs 44 and 105 are the first and 41st moving seeds in digest order.
    copy_end=$(seconds)
    copy_end=$((copy_end + 25))
    copy_attempt=0
    while running "$1"; do
        copy_attempt=$((copy_attempt + 1))
        copy_job=$1-copy-start-$copy_attempt
        launch_direct "$copy_job" "$2" 1
        collect "$copy_job" 6 4096
        if [ "$collected" -eq 0 ]; then
            direct_receipt "$copy_job" "$2" 1 1 route-pending
            mv "$out/$copy_job.out" "$out/$1-copy-start.jsonl"
            snapshot_config "$1-route-copying"
            require_pending "$1-route-copying"
            mark "growth_copy_verified id=$2 copies=3 worker=$1"
            return
        fi
        require_absent "$copy_job" "$2"
        [ "$(seconds)" -lt "$copy_end" ] && [ "$copy_attempt" -lt 120 ] ||
            fail 'moving seed did not reach the target before the copy-start deadline'
        sleep .1
    done
    fail 'growth exited before a moving seed was verified on every target'
}

line_count() {
    lines=$(wc -l <"$1") || return 1
    printf '%s\n' "$((lines + 0))"
}

# The trusted probe flushes begin before dispatch and verified after both
# acknowledgements and exact opposite-router reads. Select a complete
# request using the pair of matching records, independent of wall clocks.
witness_after() {
    awk -v fence="$2" -v first="$3" -v last="$4" -v a="$router_a" -v b="$router_b" '
        function number(key, pattern, token) {
            pattern = "\"" key "\":[0-9]+[,}]"
            if (!match($0, pattern)) return -1
            token = substr($0, RSTART + length(key) + 3, RLENGTH - length(key) - 4)
            return token + 0
        }
        function hash( token) {
            if (!match($0, /"sha256":"[0-9a-f]+"/)) return ""
            token = substr($0, RSTART + 10, RLENGTH - 11)
            return length(token) == 64 ? token : ""
        }
        NR > fence && /"schema":"forge-quorum-growth-probe-v1"/ && /}$/ {
            id = number("id")
            if (id < first || id > last) next
            writer = (id % 2 == 0 ? a : b)
            reader = (id % 2 == 0 ? b : a)
            sha = hash()
            if (sha == "" || number("write_port") != writer || number("read_port") != reader ||
                number("size_bytes") != 131072) next
            if ($0 ~ /"event":"traffic_begin"/ && number("begin_us") >= 0) {
                began[id] = number("begin_us")
                digests[id] = sha
            }
            start = number("write_start_us")
            cas = number("cas_ack_us")
            action = number("action_ack_us")
            verified = number("verified_us")
            if ($0 ~ /"event":"traffic_verified"/ && id in began && sha == digests[id] &&
                began[id] <= start && start <= cas && cas <= action && action <= verified) {
                print id
                found = 1
                exit
            }
        }
        END { exit !found }' "$1"
}

# Loading only the common helpers leaves the caller's role and mounts intact.
if [ "${growth_helpers_only:-0}" = 1 ]; then return 0; fi

set -efu
umask 077
export LC_ALL=C TMPDIR=/data PATH=/bin:/sbin:/usr/bin:/usr/sbin

fail() {
    printf 'QUORUM_GROWTH_FAIL %s\n' "$*" >&2
    if [ "${pooled:-0}" = 1 ] && [ -n "${out:-}" ]; then
        for log in pool-respawn.err router-pool.err; do
            if [ -s "$out/$log" ]; then
                printf 'QUORUM_POOL_DIAGNOSTIC %s\n' "$log" >&2
                tail -c 4096 "$out/$log" >&2 || :
                printf '\n' >&2
            fi
        done
    fi
    exit 1
}

# In guest mode a separate launcher supervises owner and voter lifetimes.
# Its control VM can only reach the fixed lab links.
repair=0 pooled=0 negative=0 loss_order= pool_fault=respawn
magic=666f7267652d636174616c6f672d636f6e6669672d763100
case "$#:${1:-}" in
    0:|1:verify-negative)
        remote=0 prefix= first_voter=127.0.0.1 abort_count=0200000000000000
        if [ "$#" = 1 ]; then negative=1; fi
        ;;
    1:guest) remote=1 prefix=guest- first_voter=198.51.100.2 abort_count=0000000000000000 ;;
    1:repair|1:guest-repair|1:guest-pool-repair|1:guest-pool-continuity|1:batch-first|1:stream-first|1:guest-batch-first|1:guest-stream-first)
        case "$1" in
            guest-repair|guest-pool-repair|guest-pool-continuity)
                remote=1 prefix=guest- first_voter=198.51.100.2
                if [ "$1" != guest-repair ]; then pooled=1; fi
                if [ "$1" = guest-pool-continuity ]; then pool_fault=continuity; fi
                ;;
            guest-*-first) remote=1 prefix=guest- first_voter=198.51.100.2 loss_order=$1 ;;
            repair) remote=0 prefix= first_voter=127.0.0.1 ;;
            *) remote=0 prefix= first_voter=127.0.0.1 loss_order=$1 ;;
        esac
        repair=1 abort_count=0000000000000000
        magic=666f7267652d636174616c6f672d636f6e6669672d326100
        ;;
    *) fail 'usage: sh run.sh [guest|repair|guest-repair|guest-pool-repair|guest-pool-continuity|verify-negative|batch-first|stream-first|guest-batch-first|guest-stream-first]' ;;
esac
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
config=/data/catalog.conf
router_a=19000 router_b=19001
if [ "$pooled" = 1 ]; then router_b=$router_a; fi
voters=19201,19202,19203
source_triple=19101,19102,19103
target_triple=19104,19105,19106
other_triple=19105,19104,19106
endpoints=http://127.0.0.1:19201,http://127.0.0.1:19202,http://127.0.0.1:19203
if [ "$remote" = 1 ]; then
    endpoints=http://198.51.100.2:19201,http://198.51.100.3:19202,http://198.51.100.4:19203
fi
peer_roster=voter1=http://127.0.0.1:19301,voter2=http://127.0.0.1:19302,voter3=http://127.0.0.1:19303

growth_start 780

if [ "$remote" = 1 ]; then
    launch init 4096 /host/forge-service guest-quorum-init "$config"
else
    start_voters
    start_owners
    launch init 4096 /host/forge-service quorum-init "$config" "$voters" "$source_triple"
fi
complete init 30 4096
bootstrap_pins
if [ "$pooled" = 1 ]; then
    launch router-pool 16384 env FORGE_MIRROR_ACKS=2 FORGE_FRONTEND_RAM_BYTES=33554432 \
        FORGE_FRONTEND_RAM_ADMISSION=second-hit /host/forge-service guest-quorum-pool "$config" "$router_a"
    listener router-pool "$router_a" 32
    mark "router_ready role=router-pool port=$router_a"
else
    start_router router-a-initial "$router_a"
    start_router router-b-initial "$router_b"
fi
if [ -n "$loss_order" ]; then
    if [ "$remote" = 1 ]; then
        . /host/outage.sh
        . /host/outage-control.sh
    fi
    . /host/pending-loss.sh
    pending_loss
    exit 0
fi
if [ "$repair" = 1 ]; then
    if [ "$remote" = 1 ]; then
        . /host/outage.sh
        . /host/outage-control.sh
    else
        . /host/faults.sh
    fi
    . /host/debt.sh
    . /host/repair.sh
    repair_trial
    exit 0
fi
probe seed seed 0 160
probe verify-seed verify 0 160
if [ "$remote" = 0 ]; then
    . /host/abort.sh
    test_abort
fi

launch prepare 4096 /host/forge-service "${prefix}"quorum-prepare "$config" 1 1 "$target_triple"
complete prepare 30 4096
snapshot_config route-pending
route_pins route-pending pending
mark 'prepared generation=1 weight=1'
stop_server router-a-initial KILL 137
start_router router-a-pending "$router_a"
probe verify-pending verify 0 160
if [ "$remote" = 1 ] && [ -f /host/traffic-plan ]; then
    . /host/traffic-trial.sh
    growth_traffic_trial
    exit 0
fi

if [ "$remote" = 0 ]; then
    for slot in 4 5 6; do
        segment=/data/owner-$slot/payload.v1.seg
        [ -f "$segment" ] && [ ! -L "$segment" ] && [ ! -s "$segment" ] ||
            fail "target owner $slot has bytes before growth"
    done
fi
# Prove a stopped copier cannot authorize a second scan or a stale takeover.
# The old worker may have transferred bytes. None are evidence of commit.
worker_status() {
    launch "$1" 4096 /host/forge-service "${prefix}"quorum-status "$config"
    complete "$1" 12 4096
    live_worker=$(sed -n 's/.*"worker_revision":\([1-9][0-9]*\).*/\1/p' "$out/$1.out")
    [ -n "$live_worker" ] && grep -q '"state":"copying"' "$out/$1.out" ||
        fail "expected a claimed, pending worker at $1"
}
worker_refusal() {
    worker_job=$1
    shift
    launch "$worker_job" 4096 /host/forge-service "$@"
    collect "$worker_job" 12 4096
    [ "$collected" -eq 1 ] && [ ! -s "$out/$worker_job.out" ] &&
        grep -q 'worker claim differs' "$out/$worker_job.err" ||
        fail "worker was not fenced at $worker_job"
}
stop_local_servers() {
    for slot in 1 2 3; do stop_server "owner-$slot" TERM 0; done
    for slot in 4 5 6; do stop_server "owner-$slot$1" TERM 0; done
    for slot in 1 2 3; do
        running "voter-$slot" || fail "voter $slot exited before shutdown"
        kill -TERM "$running_pid"
    done
    for slot in 1 2 3; do
        collect "voter-$slot" 18 16384
        case "$collected" in 0|143) ;; *) fail "voter $slot exit $collected after TERM";; esac
        mark "stopped role=voter-$slot signal=TERM status=$collected"
    done
}
if [ "$negative" = 1 ]; then
    . /host/verify-negative.sh
    verify_negative
    stop_server router-a-pending TERM 0
    stop_server router-b-initial TERM 0
    stop_local_servers -verified
    mark 'complete seeds=160 verified=160 copies=480'
    exit 0
fi
launch first-worker 16384 env FORGE_PREFILL_MIB_PER_SECOND=1 /host/forge-service \
    "${prefix}"quorum-grow "$config" 1 1 "$target_triple"
# The first worker is paced. Wait for a verified moving key on the
# destination before interrupting it, including on separate machines.
observe_copy first-worker 44
worker_status first-worker-status
first_worker=$live_worker
worker_refusal duplicate-worker "${prefix}"quorum-grow "$config" 1 1 "$target_triple"
stop_server first-worker KILL 137
worker_status after-worker-stop
[ "$first_worker" = "$live_worker" ] || fail 'worker claim changed after worker exit'
snapshot_config route-interrupted
require_pending route-interrupted
launch grow 16384 env FORGE_PREFILL_MIB_PER_SECOND=4 /host/forge-service \
    "${prefix}"quorum-resume "$config" 1 1 "$target_triple" "$first_worker"
grow_fence=0
mark "growth_started traffic_fence=$grow_fence"
# Do not reuse a key that the stopped worker already copied as evidence
# of progress by the new worker. Wait for the fenced claim, then observe
# a different moving seed going from incomplete to verified.
attempt=0
while [ "$live_worker" = "$first_worker" ]; do
    attempt=$((attempt + 1))
    [ "$attempt" -le 50 ] && running grow || fail 'takeover was not observed'
    sleep .05
    worker_status "resumed-worker-$attempt"
done
[ "$live_worker" -gt "$first_worker" ] || fail 'takeover did not fence prior worker'
worker_refusal stale-worker "${prefix}"quorum-resume "$config" 1 1 "$target_triple" "$first_worker"
mark "worker_resumed previous=$first_worker current=$live_worker"
launch traffic 131072 /host/quorum-growth-probe traffic "$router_a" "$router_b" 160 95
witness_end=$(seconds)
witness_end=$((witness_end + 30))
while running grow; do
    if [ -f "$out/traffic.out" ] && overlap=$(witness_after "$out/traffic.out" "$grow_fence" 160 254); then
        # The lookup starts after the acknowledged item and opposite-router
        # receipt are visible. An unchanged pending route proves the CAS
        # placement commit had not happened yet, even if the worker was
        # still running after committing.
        snapshot_config route-overlap
        require_pending route-overlap
        mark "growth_overlap id=$overlap"
        break
    fi
    running traffic || fail 'traffic exited before proving overlap'
    [ "$(seconds)" -lt "$witness_end" ] || fail 'foreground overlap deadline'
    sleep .05
done
[ -n "${overlap:-}" ] && grep -q ' growth_overlap id=' "$out/timeline" ||
    fail 'no complete foreground operation observed while growth was running'
# A client operation has completed under the pinned prepare. No client
# modifies seed 105. A missing target copy now and a verified triple under
# the same CONFIG later prove that the resumed scan made new progress.
launch_direct pending-seed 105 1
collect pending-seed 6 4096
require_absent pending-seed 105
mark 'growth_copy_incomplete id=105'
observe_copy grow 105
complete grow 120 16384
snapshot_config route-committed
route_pins route-committed committed
[ "$(cat "$out/route-committed.revision")" -gt "$(cat "$out/route-pending.revision")" ] ||
    fail 'the committed route did not advance past its durable prepare'
[ "$(sed -n '1,2p' "$out/route-pending.pins")" = "$(sed -n '1,2p' "$out/route-committed.pins")" ] ||
    fail 'the committed pins disagree with the prepared roster'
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

launch repeat 4096 /host/forge-service "${prefix}"quorum-grow "$config" 1 1 "$target_triple"
complete repeat 30 4096
refusal wrong-triple 1 "$other_triple"
refusal wrong-weight 2 "$target_triple"
probe verify-final verify 0 256
snapshot_config route-final
cmp -s "$out/route-final.bin" "$out/route-committed.bin" &&
    cmp -s "$out/route-final.revision" "$out/route-committed.revision" ||
    fail 'replay or refusal changed the committed route'
# Expected moved counts are fixed by the versioned guest-load-v1 corpus and
# the independent [1,1] placement. Audit each cohort on all active replicas.
direct_probe direct-seed 0 160 84
direct_probe direct-traffic 160 95 43
direct_probe direct-after 255 1 1

stop_server router-a-reopen TERM 0
stop_server router-b-reopen TERM 0
if [ "$remote" = 0 ]; then stop_local_servers ''; fi
mark 'complete seeds=160 traffic=96 verified=256'
