#!/bin/sh
. /host/common.sh
slot=$1 phase=$2 boot=$3
case "$slot" in 11) role=router-a;; 12) role=router-b;; *) fail 'bad router';; esac
bounded_marker bootstrap-ready 65
case "$phase" in
    fresh)
        [ ! -e "$config" ] && [ ! -L "$config" ] || fail 'router config already exists'
        cp /host/catalog.conf "$config"
        timeout -k 1 5 sync
        ;;
    reopen) [ -f "$config" ] && [ ! -L "$config" ] || fail 'missing retained router config';;
esac
cmp -s /host/catalog.conf "$config" || fail 'router bootstrap differs'
if [ "${DUAL_PHASE:-}" = disk-loss ]; then
    . /host/disk-loss.sh
    disk_loss_relay_start
elif [ "${DUAL_PHASE:-}" = live-loss ]; then
    . /host/live-loss.sh
    live_loss_relay_start
elif [ "${DUAL_PHASE:-}" = live-repair ]; then
    . /host/repair-relay.sh
    repair_relay_start
else
    launch relay 65536 /host/relay "$role"
    expect_line relay "^LAB_RELAY_READY role=$role$" 8
fi
# Warm and confirm the private forwarding path before starting stock workers.
# This is a read-only linearizable query; never retry a mutation.
for voter in 19201 19202 19203; do
    ready=
    for trial in 1 2 3; do
        name="voter-$voter-$trial"
        launch "$name" 8192 /host/etcdctl --endpoints="http://127.0.0.1:$voter" \
            --dial-timeout=750ms --command-timeout=2s --write-out=json \
            get /forge/v1/config --consistency=l --limit=2
        collect "$name" 4 8192
        if [ "$collected" -eq 0 ] && grep -Eq '"count":1([,}])' "$out/$name.out"; then
            ready=1
            break
        fi
    done
    if [ ! "$ready" ]; then
        tail -c 4096 "$out/$name.err" >&2
        fail "cannot verify private metadata relay to $voter"
    fi
done
if [ "$DUAL_PROFILE" = shared-large-append-v1 ]; then
    . /host/spool.sh
    growth_pool_spool=1
    router_spool=/data/router-spool
    case "$phase" in fresh) mkdir "$router_spool";; esac
    spool_directory "$router_spool"
    case "$phase" in fresh) mkdir "$router_spool/worker-0" "$router_spool/worker-1";; esac
    router_spool_empty "$router_spool"
    launch router-pool 16384 env FORGE_MIRROR_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$router_spool" \
        "$growth_tools/forge-service" quorum-pool "$config" 19000
else
    launch router-pool 16384 env FORGE_MIRROR_ACKS=2 "$growth_tools/forge-service" quorum-pool "$config" 19000
fi
listener router-pool 19000 22
parent=$running_pid
parent_birth=$running_birth

rows() { sed -n 's/^quorum-pool: worker \([01]\) pid=\([1-9][0-9]*\) ready$/\1 \2/p' "$out/router-pool.err"; }
workers() {
    worker_limit=$(($(seconds) + 8))
    while running router-pool; do
        [ "$(rows | wc -l)" -ge "$1" ] && return
        [ "$(seconds)" -lt "$worker_limit" ] || break
        sleep .05
    done
    fail 'missing original worker readiness'
}
worker_state() {
    sed -n 's/^.*) //p' "/proc/$1/stat" 2>/dev/null | awk -v parent="$parent" '
        NF>=20 && $2==parent && $20~/^[1-9][0-9]*$/ {print $1 ":" $20; ok=1}
        END{exit !ok}'
}
pool_children() (
    set +f
    awk '{for (i=1;i<=NF;i++) print $i}' /proc/"$parent"/task/*/children | sort -nu
)
if [ "$DUAL_PROFILE" = shared-large-append-v1 ]; then
    # The public address is announced only after both workers are ready.
    # Diagnostics in the bounded FIFO may still be buffered. Inspect both
    # actual children now and require their identities to survive the run.
    original=$(pool_children)
    set -- $original
    [ "$#" -eq 2 ] || fail 'expected two ready workers'
    first=$1 second=$2
else
    workers 2
    first=$(rows | awk '$1==0 {print $2}'); second=$(rows | awk '$1==1 {print $2}')
fi
case "$first:$second" in *[!0-9:]*|:*|*:) fail 'ambiguous original worker readiness';; esac
[ "$first" != "$second" ] || fail 'worker reused identity'
first_state=$(worker_state "$first")
second_state=$(worker_state "$second")
listener_id=$(readlink "/proc/$first/fd/0")
case "$listener_id" in socket:\[*\]) ;; *) fail 'missing inherited listener';; esac
[ "$(readlink "/proc/$second/fd/0")" = "$listener_id" ] || fail 'worker listener mismatch'
printf 'DUAL_ROUTER slot=%s boot=%s sha=%s parent=%s:%s first=%s:%s second=%s:%s listener=%s\n' \
    "$slot" "$boot" "$(hash "$config")" "$parent" "$parent_birth" \
    "$first" "${first_state#*:}" "$second" "${second_state#*:}" "$listener_id"
bounded_marker go 45

if [ "$DUAL_PROFILE" = standard ] && [ "$phase" = fresh ] && [ "$slot" = 11 ]; then
    bounded_marker arm-a 50
    live "$parent" "$parent_birth" || fail 'original pool died before fault'
    [ "${first_state#*:}" = "$(worker_state "$first" | cut -d : -f 2)" ] || fail 'retired worker changed'
    kill -STOP "$parent"
    stop_limit=$(($(seconds) + 4))
    while :; do
        child_start "$parent" && [ "$birth" = "$parent_birth" ] || fail 'pool identity lost'
        [ "$state" = T ] && break
        [ "$(seconds)" -lt "$stop_limit" ] || fail 'pool stop deadline'
        sleep .05
    done
    kill -KILL "$first"
    prove() {
        child_start "$parent" && [ "$state" = T ] && [ "$birth" = "$parent_birth" ] || fail 'pool escaped pause'
        [ "$(rows | wc -l)" -eq 2 ] || fail 'unexpected worker replacement'
        [ "$(worker_state "$first")" = "Z:${first_state#*:}" ] || return 1
        current=$(worker_state "$second")
        [ "${current#*:}" = "${second_state#*:}" ] && [ "${current%%:*}" != Z ] &&
            [ "$(readlink "/proc/$second/fd/0")" = "$listener_id" ] || fail 'original sibling lost'
        # The original worker roster is also checked from the real parent.
        roster=$(pool_children)
        [ "$roster" = "$(printf '%s\n%s\n' "$first" "$second" | sort -nu)" ] || fail 'unexpected child roster'
    }
    death_limit=$(($(seconds) + 4))
    until prove; do [ "$(seconds)" -lt "$death_limit" ] || fail 'worker death deadline'; sleep .05; done
    format='DUAL_%s boot=%s parent=%s:%s survivor=%s:%s retired=%s:%s listener=%s\n'
    printf "$format" A_HELD "$boot" "$parent" "$parent_birth" "$second" "${second_state#*:}" "$first" "${first_state#*:}" "$listener_id"
    bounded_marker check-a 30
    prove || fail 'worker no longer a pinned zombie'
    printf "$format" A_PROVED "$boot" "$parent" "$parent_birth" "$second" "${second_state#*:}" "$first" "${first_state#*:}" "$listener_id"
    bounded_marker resume-a 5
    live "$parent" "$parent_birth" || fail 'pool died before resume'
    kill -CONT "$parent"
    workers 3
    replacement=$(rows | tail -n 1 | cut -d ' ' -f 2)
    [ "$replacement" != "$first" ] && [ "$replacement" != "$second" ] &&
        [ "${second_state#*:}" = "$(worker_state "$second" | cut -d : -f 2)" ] &&
        [ "$(readlink "/proc/$replacement/fd/0")" = "$listener_id" ] || fail 'invalid worker replacement'
    printf 'DUAL_A_REPLACED boot=%s survivor=%s replacement=%s\n' "$boot" "$second" "$replacement"
fi

if [ "${DUAL_PHASE:-}" = disk-loss ]; then
    disk_loss_relay_open
    if [ "$slot" = 11 ]; then disk_loss_router; fi
elif [ "${DUAL_PHASE:-}" = live-loss ]; then
    live_loss_relay_cut
elif [ "${DUAL_PHASE:-}" = live-repair ]; then
    repair_relay_cut
    repair_relay_reopen
fi
if [ "$DUAL_PROFILE" = standard ] && [ "$phase" = reopen ]; then probe routed verify 254 10; fi
if [ "${DUAL_BAZEL_LIVE_REPAIR:-0}" = 1 ]; then
    bounded_marker stop 950
else
    bounded_marker stop 282
fi
if [ "$DUAL_PROFILE" = shared-large-append-v1 ]; then
    live "$parent" "$parent_birth" && [ "$(pool_children)" = "$original" ] ||
        fail 'large router pool roster changed'
    for identity in "$first:${first_state#*:}" "$second:${second_state#*:}"; do
        pid=${identity%:*}
        current=$(worker_state "$pid") || fail 'large worker exited'
        case "$current" in Z:*|X:*|x:*) fail 'dead large worker';; esac
        [ "${current#*:}" = "${identity#*:}" ] &&
            [ "$(readlink "/proc/$pid/fd/0")" = "$listener_id" ] || fail 'large worker changed'
    done
fi
stop_server router-pool TERM 0 36
stop_server relay TERM 143 5
case "${DUAL_PHASE:-}" in
    disk-loss) disk_loss_relay_receipts open ;;
    live-loss) live_loss_relay_flush ;;
esac
if [ "$DUAL_PROFILE" = shared-large-append-v1 ]; then
    router_spool_empty "$router_spool"
    printf 'DUAL_LARGE_SPOOL slot=%s boot=%s path=%s empty=1\n' "$slot" "$boot" "$router_spool"
fi
printf 'DUAL_ROUTER_COMPLETE slot=%s boot=%s\n' "$slot" "$boot"
