#!/bin/sh
# Run inside one disposable voter guest. The host launcher owns mounts and links.
set -eu
umask 077
export LC_ALL=C TMPDIR=/data

fail() {
    printf 'VOTER_FAIL slot=%s %s\n' "${slot:-?}" "$*" >&2
    exit 1
}

[ "$#" -eq 2 ] || fail 'usage: sh /host/voter.sh SLOT fresh|reopen'
slot=$1 phase=$2
case "$slot" in 1|2|3) ;; *) fail 'SLOT must be 1, 2 or 3' ;; esac
case "$phase" in fresh|reopen) ;; *) fail 'phase must be fresh or reopen' ;; esac

address=198.51.100.$((slot + 1))
client=http://$address:$((19200 + slot))
peer=http://$address:$((19300 + slot))
topology='voter1=http://198.51.100.2:19301,voter2=http://198.51.100.3:19302,voter3=http://198.51.100.4:19303'
data=/data/etcd
identity=/data/quorum-voter.identity
lock=/data/.quorum-voter-lock
pid= logger= scratch=

check_guest() {
    awk '$2 == "/data" && $3 == "ext4" && $4 ~ /(^|,)rw(,|$)/ &&
             $4 ~ /(^|,)noatime(,|$)/ { data++ }
         $2 == "/host" && $4 ~ /(^|,)ro(,|$)/ { host++ }
         END { exit !(data == 1 && host == 1) }' /proc/mounts ||
        fail 'expected a writable noatime ext4 /data and a read-only /host'
    ips=$(ip -4 addr show) || fail 'cannot inspect guest IPv4 addresses'
    printf '%s\n' "$ips" | awk -v assigned="$address/24" '
        $1 == "inet" && $2 == assigned { assigned_count++; next }
        $1 == "inet" && $2 != "127.0.0.1/8" { extra = 1 }
        END { exit !(assigned_count == 1 && !extra) }' ||
        fail "expected only $address/24 and IPv4 loopback"
    routes4=$(ip -4 route show) && routes6=$(ip -6 route show) ||
        fail 'cannot inspect guest routes'
    printf '%s\n%s\n' "$routes4" "$routes6" | awk '
        $1 == "default" || $1 == "0.0.0.0/0" || $1 == "::/0" { found = 1 }
        END { exit found }' || fail 'refusing a guest with a default route'
    [ -x /host/etcd ] && [ -x /host/etcdctl ] || fail 'missing /host/etcd or /host/etcdctl'
    [ ! -e /host/finish ] || fail 'stale finish marker'
    if [ "$phase" = fresh ]; then
        [ ! -e /host/down1 ] && [ ! -e /host/down2 ] && [ ! -e /host/restore ] ||
            fail 'stale fresh-phase marker'
    fi
}

monotonic() {
    IFS=' ' read -r uptime idle </proc/uptime || return 1
    whole=${uptime%%.*}
    case "$whole" in ''|*[!0-9]*) return 1 ;; esac
    printf '%s\n' "$whole"
}

budget() {
    now=$(monotonic) || fail 'cannot read guest uptime'
    [ "$now" -lt "$deadline" ] || fail 'phase time budget exhausted'
}

cleanup() {
    result=$1
    trap - EXIT
    trap '' HUP INT TERM
    if [ -n "$pid" ]; then
        kill -KILL "$pid" 2>/dev/null || :
        wait "$pid" 2>/dev/null || :
    fi
    if [ -n "$logger" ]; then
        kill -TERM "$logger" 2>/dev/null || :
        wait "$logger" 2>/dev/null || :
    fi
    if [ -n "$scratch" ]; then
        if [ "$result" -ne 0 ]; then
            for log in etcd.log ctl.err ctl.out; do
                [ -s "$scratch/$log" ] || continue
                printf 'VOTER_DIAGNOSTIC slot=%s %s\n' "$slot" "$log" >&2
                tail -c 2048 "$scratch/$log" >&2 || :
                printf '\n' >&2
            done
        fi
        rm -rf -- "$scratch" || result=1
    fi
    rmdir "$lock" || result=1
    exit "$result"
}

check_guest
begun=$(monotonic) || fail 'cannot read guest uptime'
deadline=$((begun + 250))
mkdir "$lock" || fail 'voter data directory has an active or unresolved run'
trap 'cleanup "$?"' EXIT
trap 'fail "received a termination signal"' HUP INT TERM
scratch=$(mktemp -d /data/.quorum-voter.XXXXXX) || fail 'cannot allocate scratch directory'

strict_data() {
    [ -d "$data" ] && [ ! -L "$data" ] &&
        [ -s "$data/member/snap/db" ] && [ ! -L "$data/member/snap/db" ] &&
        [ -f "$identity" ] && [ ! -L "$identity" ] ||
        fail 'strict reopen requires the original backend and voter identity receipt'
    if ! head -c 257 "$identity" | awk -F '=' -v slot="$slot" '
        NR == 1 && $0 !~ /^cluster=[1-9][0-9]* member=[1-9][0-9]*$/ { bad = 1 }
        NR >= 2 && NR <= 4 {
            if ($1 != sprintf("voter%d", NR - 1) || $2 !~ /^[0-9a-f]+$/ || NF != 2) bad = 1
        }
        NR == 5 && $0 != ("slot=" slot) { bad = 1 }
        END { exit !(NR == 5 && !bad && bytes <= 256) }
        { bytes += length($0) + 1 }'; then
        fail 'saved voter identity is malformed or belongs to a different slot'
    fi
    for wal in "$data"/member/wal/*.wal; do
        if [ -s "$wal" ] && [ ! -L "$wal" ]; then
            return 0
        fi
    done
    fail 'strict reopen requires a nonempty WAL segment'
}

start_etcd() {
    budget
    fifo=$scratch/log.pipe
    mkfifo "$fifo" || fail 'cannot create log pipe'
    # Keep the first 8 KiB and drain the rest without growing a file.
    (head -c 8192 >"$scratch/etcd.log"; exec cat >/dev/null) <"$fifo" &
    logger=$!
    env -i LC_ALL=C TMPDIR=/data /host/etcd \
        --name "voter$slot" --data-dir "$data" \
        --listen-client-urls "$client" --advertise-client-urls "$client" \
        --listen-peer-urls "$peer" --initial-advertise-peer-urls "$peer" \
        --initial-cluster "$topology" --initial-cluster-token forge-quorum-guest-v1 \
        --initial-cluster-state new --log-level warn --quota-backend-bytes 16777216 \
        --max-wals 2 --max-snapshots 2 >"$fifo" 2>&1 &
    pid=$!
}

alive() {
    kill -0 "$pid" 2>/dev/null || fail 'etcd exited unexpectedly'
}

stop_etcd() {
    alive
    # Stop all three concurrently during the cold transition. A serving
    # member can outlast both of its peers while it drains. Keep both
    # timings so a slow clean exit is visible independently of the limit.
    read -r stop_started _ </proc/uptime
    case "$1" in KILL) attempts=50 ;; TERM) attempts=180 ;; *) fail 'unknown stop mode' ;; esac
    kill "-$1" "$pid" || fail "could not send $1 to etcd"
    tries=0
    while kill -0 "$pid" 2>/dev/null; do
        [ "$tries" -lt "$attempts" ] || fail "etcd did not exit after $1"
        tries=$((tries + 1))
        sleep .1
    done
    status=0
    wait "$pid" || status=$?
    read -r stop_finished _ </proc/uptime
    printf 'VOTER_EXIT slot=%s signal=%s status=%s start=%s end=%s\n' \
        "$slot" "$1" "$status" "$stop_started" "$stop_finished"
    pid=
    wait "$logger" || fail 'etcd log reader failed'
    logger=
    rm "$fifo" || fail 'could not remove log pipe'
    case "$1:$status" in KILL:137|TERM:0|TERM:143) ;; *)
        fail "etcd exit $status after $1"
        ;;
    esac
}

ctl() (
    # The file-size cap applies only to the short-lived client, never to etcd WALs.
    ulimit -f 16
    exec timeout -k 1 4 env -i LC_ALL=C TMPDIR=/data /host/etcdctl \
        --endpoints="$client" --dial-timeout=1s --command-timeout=2s "$@"
)

capture_identity() {
    ctl endpoint health >"$scratch/ctl.out" 2>"$scratch/ctl.err" || return 1
    budget
    ctl --write-out=json endpoint status >"$scratch/ctl.out" 2>"$scratch/ctl.err" || return 1
    # Keep the 64-bit etcd IDs as decimal strings. awk doubles cannot represent them exactly.
    awk '
        function identifier(key,    pattern, value) {
            pattern = "\"" key "\"[[:space:]]*:[[:space:]]*[0-9]+"
            if (!match($0, pattern)) return ""
            value = substr($0, RSTART, RLENGTH)
            sub(/^.*:[[:space:]]*/, "", value)
            if (length(value) > 20 || value !~ /^[1-9][0-9]*$/) return ""
            return value
        }
        NR == 1 {
            cluster = identifier("cluster_id"); member = identifier("member_id")
            if ($0 !~ /"version"[[:space:]]*:[[:space:]]*"3\.7\.5"/) bad = 1
        }
        END {
            if (NR != 1 || bad || cluster == "" || member == "") exit 1
            printf "cluster=%s member=%s\n", cluster, member
        }' "$scratch/ctl.out" >"$scratch/current" || return 1
    budget
    ctl --write-out=simple member list >"$scratch/ctl.out" 2>"$scratch/ctl.err" || return 1
    awk -F ', ' '
        {
            slot = substr($3, 6) + 0
            if (NF != 6 || $1 !~ /^[0-9a-f]+$/ || length($1) > 16 || $1 ~ /^0+$/ ||
                $2 != "started" || $3 !~ /^voter[123]$/ || $6 != "false" ||
                $4 != sprintf("http://198.51.100.%d:%d", slot + 1, 19300 + slot) ||
                $5 != sprintf("http://198.51.100.%d:%d", slot + 1, 19200 + slot) ||
                seen["id=" $1]++ || ids[slot] != "") bad = 1
            ids[slot] = $1
        }
        END {
            if (NR != 3 || bad) exit 1
            for (i = 1; i <= 3; i++) printf "voter%d=%s\n", i, ids[i]
        }' "$scratch/ctl.out" >>"$scratch/current" || return 1
    printf 'slot=%s\n' "$slot" >>"$scratch/current"
}

wait_identity() {
    started=$(monotonic) || fail 'cannot read startup time'
    until=$((started + 40))
    while :; do
        budget
        alive
        [ "$now" -lt "$until" ] || fail 'timed out waiting for healthy voter identity'
        if capture_identity; then
            alive
            budget
            return
        fi
        sleep 1
    done
}

wait_marker() {
    while :; do
        budget
        [ -z "$pid" ] || alive
        [ ! -f "/host/$1" ] || return 0
        [ ! -e /host/finish ] || fail "finish arrived before $1"
        sleep 1
    done
}

require_same_identity() {
    cmp -s "$identity" "$scratch/current" || fail 'voter or cluster identity changed'
}

if [ "$phase" = fresh ]; then
    [ ! -e "$data" ] && [ ! -L "$data" ] && [ ! -e "$identity" ] && [ ! -L "$identity" ] ||
        fail 'fresh phase requires an unused voter volume'
    mkdir "$data" || fail 'cannot create etcd data directory'
else
    strict_data
fi
start_etcd
wait_identity
if [ "$phase" = fresh ]; then
    mv "$scratch/current" "$identity" || fail 'cannot publish voter identity'
    timeout -k 1 5 sync || fail 'cannot sync voter identity'
else
    require_same_identity
fi
budget
printf 'VOTER_READY slot=%s\n' "$slot"

if [ "$phase" = fresh ] && [ "$slot" -ne 3 ]; then
    wait_marker "down$slot"
    stop_etcd KILL
    printf 'VOTER_DOWN slot=%s\n' "$slot"
    wait_marker restore
    strict_data
    start_etcd
    wait_identity
    require_same_identity
    printf 'VOTER_REJOINED slot=%s\n' "$slot"
fi

wait_marker finish
stop_etcd TERM
printf 'VOTER_FINISHED slot=%s\n' "$slot"
