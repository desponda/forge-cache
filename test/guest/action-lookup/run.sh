#!/bin/sh
# Disposable Linux guest. Stage the inputs and AWK helper beside this script.
set -eu
umask 077
export LC_ALL=C

fail() { printf 'ACTION_PAIR_FAIL %s\n' "$*" >&2; exit 1; }
clock() { read -r elapsed rest </proc/uptime; printf '%s\n' "${elapsed%%.*}"; }
[ "$(uname -s)" = Linux ] || fail "Linux required"
[ "$#" -le 1 ] || fail "usage: run.sh [ABSOLUTE_PRIVATE_SCRATCH_PARENT]"
inputs=$(cd -- "$(dirname -- "$0")" && pwd -P)
for tool in timeout awk cmp dd env grep mkfifo mktemp sha256sum wget wc sed tr tail sleep; do
    command -v "$tool" >/dev/null || fail "missing $tool"
done
scratch=${1:-/tmp}
case "$scratch" in /*) ;; *) fail "absolute scratch parent required";; esac
[ -d "$scratch" ] && [ -w "$scratch" ] || fail "scratch parent unavailable"
root=$(mktemp -d "$scratch/forge-action-pair.XXXXXXXX")
printf 'ACTION_PAIR_DIRECTORY %s\n' "$root"
finish_by=$(( $(clock) + 468 ))
deadline=$finish_by
arm=''
pids=''
readers=''

cleanup() {
    [ -n "$pids$readers" ] || return 0
    if [ -n "$pids" ]; then kill -TERM $pids 2>/dev/null || :; fi
    remaining_polls=50
    while [ "$remaining_polls" -gt 0 ]; do
        live=''
        for pid in $pids $readers; do
            if kill -0 "$pid" 2>/dev/null; then live="$live $pid"; fi
        done
        [ -n "$live" ] || break
        sleep 0.2
        remaining_polls=$((remaining_polls - 1))
    done
    if [ -n "$live" ]; then kill -KILL $live 2>/dev/null || :; fi
    for pid in $pids; do wait "$pid" 2>/dev/null || :; done
    reader_ok=yes
    for pid in $readers; do wait "$pid" || reader_ok=no; done
    pids='' readers=''
    [ -z "$live" ] && [ "$reader_ok" = yes ]
}
on_exit() {
    rc=$?
    trap - EXIT HUP INT TERM
    cleanup || rc=1
    if [ "$rc" -ne 0 ] && [ -n "$arm" ]; then
        printf 'ACTION_PAIR_FAILED_ARM %s\n' "${arm##*/}" >&2
        if [ -s "$arm/hits.json" ] && [ "$(wc -c <"$arm/hits.json")" -le 32768 ]; then
            printf 'ACTION_PAIR_PARTIAL_EVIDENCE %s %s\n' "${arm##*/}" "$(cat "$arm/hits.json")" >&2
        fi
        for log in "$arm"/*.err; do
            [ -s "$log" ] || continue
            printf '%s\n' "${log##*/}" >&2
            tail -n 4 "$log" >&2
        done
    fi
    exit "$rc"
}
trap on_exit EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

bounded() (
    seconds=$1; shift
    remaining=$((deadline - $(clock) - 2))
    [ "$remaining" -gt 0 ] || fail "time budget exhausted"
    [ "$seconds" -le "$remaining" ] || seconds=$remaining
    timeout -k 2 "$seconds" "$@"
)
validate_inputs() {
    for name in forge-before forge-after quorum-load etcd etcdctl; do
        file=$inputs/$name
        [ -f "$file" ] && [ ! -L "$file" ] && [ -x "$file" ] &&
            [ "$(wc -c <"$file")" -le 100663296 ] || fail "invalid input $name"
    done
    runner=$inputs/run.sh
    [ -f "$runner" ] && [ ! -L "$runner" ] && [ "$(wc -c <"$runner")" -le 32768 ] || fail "invalid runner"
    for name in SHA256SUMS SOURCE timing.awk counters.awk; do
        file=$inputs/$name
        [ -f "$file" ] && [ ! -L "$file" ] && [ "$(wc -c <"$file")" -le 8192 ] ||
            fail "invalid input $name"
    done
    awk '
        NF!=2 || length($1)!=64 || $1 !~ /^[0-9a-f]+$/ { exit 1 }
        $2 !~ /^(forge-before|forge-after|quorum-load|etcd|etcdctl)$/ || seen[$2]++ { exit 1 }
        $2=="forge-before" {a=$1}
        $2=="forge-after" {b=$1}
        END { if(NR!=5 || a==b) exit 1 }
    ' "$inputs/SHA256SUMS" || fail "input hash manifest"
    awk '
        NF!=2 || length($2)!=40 || $2 !~ /^[0-9a-f]+$/ { exit 1 }
        NR==1 && ($1!="control" || $2!="c63c5ce04c6fb5f873b1c4806219e8cba2d05e52") {exit 1}
        NR==2 {if ($1!="candidate" || $2=="c63c5ce04c6fb5f873b1c4806219e8cba2d05e52") exit 1; candidate=$2}
        NR==3 && ($1!="driver" || $2!=candidate) {exit 1}
        END { if(NR!=3) exit 1 }
    ' "$inputs/SOURCE" || fail "source receipt"
    (cd "$inputs" && bounded 12 sha256sum -c SHA256SUMS)
}
validate_inputs
bounded 5 "$inputs/etcd" --version >"$root/etcd-version"
bounded 5 "$inputs/etcdctl" version >"$root/etcdctl-version"
grep -Fxq 'etcd Version: 3.7.5' "$root/etcd-version" &&
    grep -Fxq 'etcdctl version: 3.7.5' "$root/etcdctl-version" || fail "etcd and etcdctl 3.7.5 required"
cp "$inputs/SOURCE" "$inputs/SHA256SUMS" "$root/"
(cd "$inputs" && sha256sum run.sh timing.awk counters.awk) >"$root/FIXTURE.sha256"
cat "$root/SOURCE" "$root/SHA256SUMS" "$root/FIXTURE.sha256"

alive() {
    for pid in $pids; do kill -0 "$pid" 2>/dev/null || fail "lab child exited"; done
}
start() {
    name=$1; shift
    # Bound logs without imposing a file-size limit on stores or the voter WAL.
    for stream in out err; do
        log=$arm/$name.$stream
        mkfifo "$log.pipe"
        (dd bs=1 count=65537 of="$log" 2>/dev/null && exec cat >/dev/null) <"$log.pipe" &
        readers="$readers $!"
    done
    env -i LC_ALL=C TMPDIR="$arm" TOKIO_WORKER_THREADS=2 "$@" >"$arm/$name.out.pipe" 2>"$arm/$name.err.pipe" &
    pids="$pids $!"
}
ready() {
    until [ -f "$arm/$1.out" ] && grep -Fxq "$2" "$arm/$1.out"; do
        alive
        [ "$(clock)" -lt "$ready_by" ] || fail "$1 readiness"
        sleep 0.1
    done
}
admin() (
    seconds=$1; verb=$2; shift 2
    bounded "$seconds" env -i LC_ALL=C TMPDIR="$arm" TOKIO_WORKER_THREADS=2 FORGE_MIRROR_ACKS=2 \
        "$forge" "$verb" "$arm/bootstrap" "$@"
)
status_at() {
    admin 8 quorum-status >"$arm/$1-status.json" 2>"$arm/$1-status.err"
    [ "$(wc -c <"$arm/$1-status.json")" -le 4096 ] &&
        [ "$(wc -l <"$arm/$1-status.json")" -eq 1 ] || fail "$1 status framing"
    grep -oE '"revision":[1-9][0-9]*' "$arm/$1-status.json" >"$arm/$1-revision"
    [ "$(wc -l <"$arm/$1-revision")" -eq 1 ] || fail "$1 status revision"
    revision_field=$(cat "$arm/$1-revision")
    expected_status=$(printf '{"aborts":0,"acks":2,"actions":%s,"destination":null,"generation":1,"groups":[[19101,19102,19103],[19104,19105,19106]],"objects":%s,"repairs":0,%s,"state":"active","weight":null,"worker_revision":null}' \
        "$3" "$2" "$revision_field")
    grep -Fxq "$expected_status" "$arm/$1-status.json" || fail "$1 catalog status"
    admin 22 quorum-health >"$arm/$1-health.json" 2>"$arm/$1-health.err"
    [ "$(wc -c <"$arm/$1-health.json")" -le 16384 ] &&
        [ "$(wc -l <"$arm/$1-health.json")" -eq 1 ] || fail "$1 health framing"
    grep -Fq '"schema":"forge-quorum-health-v1"' "$arm/$1-health.json" || fail "$1 health schema"
    grep -Fq "$(cat "$arm/$1-revision")," "$arm/$1-health.json" || fail "$1 health revision"
    [ "$(grep -o '"responding_members":3' "$arm/$1-health.json" | wc -l)" -eq 2 ] ||
        fail "$1 owner group count"
    [ "$(grep -o '"status":"ok"' "$arm/$1-health.json" | wc -l)" -eq 6 ] ||
        fail "$1 pinned member health"
    for field in '"weight":1[,}]' '"buckets":32768[,}]'; do
        [ "$(grep -oE "$field" "$arm/$1-health.json" | wc -l)" -eq 2 ] ||
            fail "$1 group weight or placement split"
    done
    sha256sum "$arm/bootstrap" | awk '
        NR==1 && length($1)==64 && $1 ~ /^[0-9a-f]+$/ {print $1; valid=1}
        END {if(NR!=1 || !valid) exit 1}
    ' >"$arm/$1-bootstrap" || fail "$1 bootstrap digest"
}
scrape() {
    for slot in 1 2 3 4 5 6; do
        port=$((19400+slot))
        (ulimit -f 128; bounded 4 env -i PATH=/usr/bin:/bin LC_ALL=C \
            wget -qO - "http://127.0.0.1:$port/metrics") >"$arm/$1-$port.prom" ||
            fail "$1 owner $slot metrics"
    done
    awk -v individual="$arm/$1-owner-metrics" '
      BEGIN {
        series["forge_cache_batch_read_blobs_calls_total{outcome=\"ok\"}"]=1
        series["forge_cache_batch_read_blobs_calls_total{outcome=\"error\"}"]=2
        series["forge_cache_batch_read_blobs_items_total{outcome=\"hit\"}"]=3
        series["forge_cache_batch_read_blobs_items_total{outcome=\"miss\"}"]=4
        series["forge_cache_batch_read_blobs_items_total{outcome=\"error\"}"]=5
        series["forge_cache_batch_read_blobs_verified_bytes_total"]=6
        series["forge_cache_bytestream_reads_total{role=\"origin\"}"]=7
        series["forge_cache_bytestream_reads_total{role=\"joined\"}"]=8
      }
      $1 in series {
        key=series[$1]
        if(seen[FILENAME,key]++ || NF!=2 || $2 !~ /^[0-9]+$/ || $2>100000000) bad=1
        slot=substr(FILENAME,length(FILENAME)-5,1)+0
        group=slot>3?1:0
        count[group,key]++; total[group,key]+=$2
        owner[slot,key]=$2
      }
      END {
        for(group=0;group<2;group++)
          for(i=1;i<=8;i++) if(count[group,i]!=3) bad=1
        if(bad) exit 1
        for(slot=1;slot<=6;slot++) {
          for(i=1;i<=8;i++) printf("%s%.0f", (i==1 ? "" : " "), owner[slot,i]) >individual
          printf "\n" >individual
        }
        for(group=0;group<2;group++) {
          for(i=1;i<=8;i++) printf("%s%.0f", (i==1 ? "" : " "), total[group,i])
          printf "\n"
        }
      }
    ' "$arm"/"$1"-1940[1-6].prom >"$arm/$1-metrics" || fail "$1 metrics schema"
}

run_arm() {
    label=$1 variant=$2
    arm="$root/$label" forge="$inputs/forge-$variant"
    deadline=$(( $(clock) + 110 ))
    [ "$deadline" -le "$finish_by" ] || deadline=$finish_by
    mkdir "$arm"
    tcp_tables=/proc/net/tcp
    if [ -r /proc/net/tcp6 ]; then tcp_tables="$tcp_tables /proc/net/tcp6"; fi
    awk '
        BEGIN {
            for(i=19000;i<=19001;i++) ports[sprintf("%04X",i)]=1
            for(i=19101;i<=19106;i++) ports[sprintf("%04X",i)]=1
            for(i=19201;i<=19203;i++) ports[sprintf("%04X",i)]=1
            for(i=19301;i<=19303;i++) ports[sprintf("%04X",i)]=1
            for(i=19401;i<=19406;i++) ports[sprintf("%04X",i)]=1
        }
        $4=="0A" {split($2, addr, ":"); if (addr[2] in ports) exit 1}
    ' $tcp_tables || fail "fixture port already listening"
    printf 'ACTION_PAIR_BEGIN %s %s\n' "$label" "$variant"
    endpoints=http://127.0.0.1:19201,http://127.0.0.1:19202,http://127.0.0.1:19203
    roster=voter1=http://127.0.0.1:19301,voter2=http://127.0.0.1:19302,voter3=http://127.0.0.1:19303
    token="forge-action-$$-$label"
    for slot in 1 2 3; do
        peer="http://127.0.0.1:$((19300+slot))" client="http://127.0.0.1:$((19200+slot))"
        start "voter$slot" "$inputs/etcd" --name "voter$slot" --data-dir "$arm/voter$slot" \
            --listen-peer-urls "$peer" --initial-advertise-peer-urls "$peer" \
            --listen-client-urls "$client" --advertise-client-urls "$client" \
            --initial-cluster "$roster" --initial-cluster-state new --initial-cluster-token "$token" \
            --log-level warn --quota-backend-bytes 16777216 --max-wals 2 --max-snapshots 2
    done
    healthy=no
    for attempt in 1 2 3 4 5 6 7 8; do
        alive
        if bounded 3 env -i LC_ALL=C "$inputs/etcdctl" --endpoints="$endpoints" --dial-timeout=1s \
            --command-timeout=2s endpoint health >"$arm/voter-$attempt.out" 2>"$arm/voter-$attempt.err"; then
            healthy=yes
            break
        fi
        sleep 0.25
    done
    [ "$healthy" = yes ] || fail "voter readiness"
    ready_by=$(( $(clock) + 12 ))
    [ "$ready_by" -le "$deadline" ] || ready_by=$deadline
    for slot in 1 2 3 4 5 6; do
        mkdir "$arm/owner$slot"
        start "owner$slot" FORGE_PREFILL_SOURCE=1 FORGE_MAX_BYTES=33554432 FORGE_MAX_OBJECTS=4096 \
            FORGE_MAX_PARTS=8192 FORGE_INVENTORY_PORT="$((19400+slot))" \
            "$forge" "$arm/owner$slot" "$((19100+slot))"
    done
    for slot in 1 2 3 4 5 6; do
        ready "owner$slot" "127.0.0.1:$((19100+slot)) inventory=127.0.0.1:$((19400+slot))"
    done
    admin 8 quorum-init 19201,19202,19203 19101,19102,19103 19104,19105,19106 \
        >"$arm/init.out" 2>"$arm/init.err"
    ready_by=$(( $(clock) + 12 ))
    [ "$ready_by" -le "$deadline" ] || ready_by=$deadline
    for port in 19000 19001; do
        start "router-$port" FORGE_MIRROR_ACKS=2 "$forge" quorum-router "$arm/bootstrap" "$port"
    done
    for port in 19000 19001; do ready "router-$port" "127.0.0.1:$port"; done
    status_at before 0 0
    scrape before
    (ulimit -f 64; bounded 72 env -i LC_ALL=C TOKIO_WORKER_THREADS=2 TMPDIR="$arm" \
        "$inputs/quorum-load" action-hits 19000 19001 --split-22) >"$arm/hits.json" 2>"$arm/load.err"
    [ "$(wc -c <"$arm/hits.json")" -le 32768 ] && [ "$(wc -l <"$arm/hits.json")" -eq 1 ] ||
        fail "action-hits receipt framing"
    awk -f "$inputs/timing.awk" "$arm/hits.json" >"$arm/timing" || fail "invalid action receipt or ranks"
    sed -n '1p' "$arm/timing" >"$arm/action-result"
    if [ -f "$root/action-result" ]; then
        cmp -s "$arm/action-result" "$root/action-result" || fail "action identity changed between arms"
    else
        cp "$arm/action-result" "$root/action-result"
    fi
    status_at after 22 1
    cmp -s "$arm/before-revision" "$arm/after-revision" || fail "placement revision changed"
    cmp -s "$arm/before-bootstrap" "$arm/after-bootstrap" || fail "bootstrap membership changed"
    printf 'ACTION_PAIR_MEMBERSHIP %s bootstrap_sha256=%s\n' "$label" "$(cat "$arm/after-bootstrap")"
    scrape after
    awk '
        NR<=6 {for (i=1;i<=8;i++) before[NR,i]=$i; next}
        {for (i=1;i<=8;i++) if ($i+0<before[NR-6,i]+0) bad=1}
        END {if (NR!=12 || bad) exit 1}
    ' "$arm/before-owner-metrics" "$arm/after-owner-metrics" || fail "owner counter reset"
    alive
    printf 'ACTION_PAIR_METRIC_EDGES %s before=[%s] after=[%s]\n' \
        "$label" "$(tr '\n' ';' <"$arm/before-metrics")" "$(tr '\n' ';' <"$arm/after-metrics")"
    awk -v variant="$variant" -f "$inputs/counters.awk" "$arm/before-metrics" "$arm/after-metrics" \
        >"$arm/delta" || fail "unexpected $variant owner counts $(cat "$arm/delta")"
    cleanup || fail "lab children or log capture failed during shutdown"
    for pipe in "$arm"/*.pipe; do
        log=${pipe%.pipe}
        [ "$(wc -c <"$log")" -le 65536 ] || fail "child log overflow ${log##*/}"
        rm "$pipe"
    done
    printf 'ACTION_PAIR_TIMING %s %s\n' "$label" "$(sed -n '2p' "$arm/timing")"
    printf 'ACTION_PAIR_COUNTS %s %s\n' "$label" "$(cat "$arm/delta")"
    printf 'ACTION_PAIR_RECEIPT %s %s\n' "$label" "$(cat "$arm/hits.json")"
    printf 'ACTION_PAIR_STATUS %s %s\n' "$label" "$(cat "$arm/after-status.json")"
    arm=''
}
run_arm 01-before before
run_arm 02-after after
run_arm 03-after after
run_arm 04-before before
deadline=$finish_by
validate_inputs
(cd "$inputs" && sha256sum -c "$root/FIXTURE.sha256")
cmp -s "$root/SOURCE" "$inputs/SOURCE" && cmp -s "$root/SHA256SUMS" "$inputs/SHA256SUMS" ||
    fail "staged receipts changed"
[ "$(clock)" -le "$finish_by" ] || fail "guest budget exceeded"
printf 'ACTION_PAIR_COMPLETE arms=4\n'
