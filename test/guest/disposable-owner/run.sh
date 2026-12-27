#!/usr/bin/env bash
# Disposable Linux guest only. An external harness withdraws the failed
# filesystem. This runner never opens devices or changes mount state.
set -euo pipefail
umask 077
unset CDPATH
export PATH=/usr/bin:/bin LC_ALL=C

die() { printf 'disposable-owner: %s\n' "$*" >&2; exit 1; }
[[ $# == 10 && $1 == --disposable ]] ||
    die 'usage: run.sh --disposable FORGE BAZEL ETCD ETCDCTL STABLE OWNER1 OWNER2 OWNER3 SPARE'
if [[ ${FORGE_BUILD_IO+x} && $FORGE_BUILD_IO != 1 ]]; then
    die 'FORGE_BUILD_IO must be unset or exactly 1'
fi
[[ $(uname -s) == Linux && $EUID != 0 ]] || die 'requires an unprivileged Linux guest'
forge=$2 bazel=$3 etcd=$4 ctl=$5 stable=$6
owner_root=([1]="$7" [2]="$8" [3]="$9")
spare_root=${10}
for tool in "$forge" "$bazel" "$etcd" "$ctl"; do
    [[ $tool == /* && -f $tool && -x $tool ]] || die "expected executable path: $tool"
done
[[ $stable == /* && -d $stable && ! -L $stable && -O $stable &&
    $(realpath -e -- "$stable") == "$stable" && $(stat -c %a -- "$stable") == 700 ]] ||
    die 'expected a private evidence directory'
checkout=$(cd -- "$(dirname -- "$0")/../../.." && pwd -P)
suite=$checkout/test/guest/disposable-owner
source "$suite/actors.sh"
source "$suite/volumes.sh"
if [[ ${FORGE_BUILD_IO-} == 1 ]]; then
    source "$suite/build-io.sh"
fi
source "$suite/volume-controls.sh"
source "$suite/workspace.sh"
source "$suite/ledger.sh"
source "$suite/copy.sh"

run=$(mktemp -d -- "$stable/forge-disposable.XXXXXXXX")
printf 'Evidence directory: %s\n' "$run"
config=$run/quorum.conf
clean=(env -i PATH=/usr/bin:/bin LC_ALL=C)
pins=()
disposable_pass='FORGE_DISPOSABLE_OWNER_PASS generation=2 builds=12 hits=9 repairs=0'
build_io_complete=0

cleanup() {
    local rc=$?
    trap - EXIT HUP INT TERM
    actors_cleanup || rc=1
    if ((rc == 0 && build_io_complete)); then
        printf '%s\n' "$disposable_pass" >>"$run/build-io.tsv" || rc=1
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

quorum() {
    local verb=$1
    shift
    timeout -k 2s 25 "${clean[@]}" FORGE_MIRROR_ACKS=2 \
        "$forge" "$verb" "$config" "$@"
}

voters() {
    local phase=$1 n client peer end
    local peers=voter1=http://127.0.0.1:2380,voter2=http://127.0.0.1:2382,voter3=http://127.0.0.1:2384
    local urls=http://127.0.0.1:2379,http://127.0.0.1:2381,http://127.0.0.1:2383
    for n in 1 2 3; do
        client=http://127.0.0.1:$((2377 + 2 * n))
        peer=http://127.0.0.1:$((2378 + 2 * n))
        if [[ $phase == existing ]]; then
            [[ -s $run/voter-$n/member/snap/db ]] || die "missing voter $n store"
        fi
        actor_start "voter$n" "voter$n-$phase" 0 "${clean[@]}" GOMAXPROCS=2 GOMEMLIMIT=384MiB \
            "$etcd" --name "voter$n" --data-dir "$run/voter-$n" \
            --listen-client-urls "$client" --advertise-client-urls "$client" \
            --listen-peer-urls "$peer" --initial-advertise-peer-urls "$peer" \
            --initial-cluster "$peers" --initial-cluster-token forge-disposable-owner-v1 \
            --initial-cluster-state "$phase" --quota-backend-bytes 268435456 \
            --max-wals 5 --max-snapshots 5 --auto-compaction-mode periodic \
            --auto-compaction-retention 1h --log-level warn
    done
    end=$((SECONDS + 35))
    until timeout -k 1s 5s "${clean[@]}" "$ctl" --endpoints="$urls" --dial-timeout=1s \
        --command-timeout=2s endpoint health >"$run/$phase.health" 2>&1; do
        (( SECONDS < end )) || die 'voters failed to become healthy'
        sleep .2
    done
    for n in 1 2 3; do
        _actor_listener "${_actor_pids[voter$n]}" "$((2377 + 2 * n))" ||
            die "voter $n does not own its client port"
    done
}

prepare() {
    local index=$1 dir=$2 pin other
    pin=$(timeout -k 2s 20s "${clean[@]}" "$forge" prepare-member --large "$dir")
    [[ $pin =~ ^[0-9a-f]{64}$ && $pin =~ [a-f1-9] ]] || die 'bad member identity'
    for other in "${pins[@]}"; do
        [[ $pin != "$other" ]] || die 'member identity reused'
    done
    pins[index]=$pin
    printf '%s\n' "$pin" >"$run/member-$index"
}

owner() {
    local n=$1 phase=$2 dir=$3 port=$((19100 + $1))
    actor_start "owner$n" "owner$n-$phase" "$port" "${clean[@]}" \
        TOKIO_WORKER_THREADS=2 FORGE_REQUIRE_EXISTING_STORE=1 FORGE_LARGE_BLOBS=1 \
        FORGE_LARGE_INVENTORY=1 FORGE_MAX_BYTES=268435456 FORGE_MAX_OBJECTS=65536 \
        FORGE_MAX_PARTS=262144 "$forge" "$dir" "$port"
}

routers() {
    local phase=$1 n port scratch
    local -a options
    for n in 1 2; do
        port=$((18999 + n))
        scratch=$run/router-$n-$phase
        mkdir -m 700 -- "$scratch"
        options=()
        if ((n == 1)); then options=(FORGE_LARGE_ACTION_ACKS=2); fi
        actor_start "router$n" "router$n-$phase" "$port" "${clean[@]}" TOKIO_WORKER_THREADS=2 \
            FORGE_MIRROR_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$scratch" "${options[@]}" \
            "$forge" quorum-router "$config" "$port"
    done
}

check_capacity() {
    local phase=$1 second=$2 n pin rev
    quorum quorum-capacity >"$run/$phase.capacity"
    grep -Fq '"complete":true,' "$run/$phase.capacity" || die "incomplete $phase capacity"
    rev=$(ledger_field "$(cat "$run/$phase.status")" revision)
    [[ $rev =~ ^[1-9][0-9]*$ ]] &&
        grep -Fq "\"revision\":$rev," "$run/$phase.capacity" || die "stale $phase capacity"
    for n in 1 2 3; do
        pin=${pins[n]}
        if ((n == 2)); then pin=$second; fi
        grep -Eq "\"expected_member\":\"$pin\",\"port\":$((19100 + n))[,}]" "$run/$phase.capacity" ||
            die "$phase pin differs for slot $n"
    done
}

# Withdraw the filesystem, not just its process or directory name. The guest
# harness watches cut-ready and unmounts only its provisioned second owner.
prove_absent() {
    local inode id device target
    read -r inode id device target <<<"${disposable_volume_ids[2]}"
    awk -v id="$id" -v device="$device" '
        $1 == id || $3 == device { seen=1 }
        END {exit NR == 0 || seen}
    ' /proc/self/mountinfo
}

lose_owner() {
    local end
    volumes_prove original
    actors_mark
    actor_cut owner2
    (set -o noclobber; : >"$run/cut-ready")
    end=$((SECONDS + 35))
    until prove_absent; do
        (( SECONDS < end )) || die 'original owner filesystem is still attached'
        sleep .1
    done
    actors_prove
    volumes_prove lost
}

replace_owner() {
    local end totals count bytes
    volumes_prove lost
    [[ $(volume_identity "$spare_root" spare empty) == "${disposable_volume_ids[4]}" ]] ||
        die 'replacement must still be empty'
    prepare 4 "$spare_root"
    owner 2 spare "$spare_root"
    mkdir -m 700 -- "$run/coordinator"
    run_copy
    totals=$(grep -oE '"size":"[0-9]+"' "$run/published.receipts.rows" |
        cut -d '"' -f 4 | awk '{bytes += $1} END {printf "%d %.0f\n", NR, bytes}')
    read -r count bytes <<<"$totals"
    printf 'state=active generation=2 covered=%s scanned=%s verified=%s logical_bytes=%s\n' \
        "$count" "$count" "$count" "$bytes" |
        cmp -s - "$run/rebuild.out" || die 'replacement coverage differs from published receipts'
    cat "$run/rebuild.out"
    # The catalog rebuild and the routers' ticket workers converge separately.
    end=$((SECONDS + 60))
    while :; do
        quorum quorum-status >"$run/rejoining.status"
        if grep -Fq '"repairs":0,' "$run/rejoining.status"; then break; fi
        (( SECONDS < end )) || die 'replacement left outstanding repair tickets'
        sleep .25
    done
    actors_prove
    volumes_prove replaced
    prove_absent
    ledger_recovered recovered
    check_capacity recovered "${pins[4]}"
}

stop_team() {
    local actor
    for actor in router1 router2 owner2 voter1 voter2 voter3; do
        actor_stop "$actor"
    done
}

build() {
    printf 'Bazel phase=%s router=%s input=%s expected_hits=%s\n' "$@"
    workspace_build "$@"
    grep '^After outcomes |' "$run/$1.explain"
}

volume_controls
volumes_check
if [[ ${FORGE_BUILD_IO-} == 1 ]]; then
    (set -o noclobber; : >"$run/build-io.tsv") || die 'cannot create fresh build I/O evidence'
fi
printf '%s\n' "${disposable_volume_ids[@]}" >"$run/filesystems"
workspace_prepare
voters new
for slot in 1 2 3; do
    prepare "$slot" "${owner_root[slot]}"
    owner "$slot" initial "${owner_root[slot]}"
done
quorum quorum-init-large 2379,2381,2383 19101,19102,19103 >"$run/init.out"
routers initial
build warmup 19000 warmup 0
build warm-hit 19001 warmup 1
ledger_warm
check_capacity warmup "${pins[2]}"

lose_owner
build published 19000 fresh 0
ledger_outage published
cat "$run/published.status"
actors_prove
build outage-hit 19001 fresh 1
ledger_outage unavailable
actors_prove
prove_absent

replace_owner
# Only the replacement can now supply either artifact. Neither router has
# a retained RAM cache. Both builds have fresh client state and uploads off.
actor_stop owner1
actor_stop owner3
build spare-warm 19001 warmup 1
build spare-fresh 19000 fresh 1
build spare-during 19001 overlap 1
actors_prove
prove_absent
stop_team

volumes_prove replaced
voters existing
owner 1 cold "${owner_root[1]}"
owner 2 cold "$spare_root"
owner 3 cold "${owner_root[3]}"
routers cold
build cold-hit 19001 fresh 1
ledger_recovered cold
check_capacity cold "${pins[4]}"
cat "$run/cold.status"
# A final read with both survivors stopped exercises the strictly reopened
# replacement, including the action published after the rebuild began.
actor_stop owner1
actor_stop owner3
build cold-during 19000 overlap 1
build cold-large 19001 fresh 1
stop_team
volumes_prove replaced
prove_absent
for dir in "$run/coordinator" "$run"/router-{1,2}-{initial,cold}; do
    entry=$(find "$dir" -mindepth 1 -maxdepth 1 -print -quit)
    [[ -z $entry ]] || die "scratch survived shutdown: $dir"
done
printf '%s\n' "$disposable_pass"
if [[ ${FORGE_BUILD_IO-} == 1 ]]; then
    build_io_complete=1
fi
