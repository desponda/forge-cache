#!/bin/bash
# Shell integration tests only. Stubs do not listen or touch any real store.
set -euo pipefail
[[ $(uname -s) == Linux ]] || { echo 'test-kit.sh requires Linux' >&2; exit 1; }
umask 077
kit=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/forge-team-cache
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
root=$tmp/state
bin=$tmp/bin
mkdir "$bin"

cat >"$bin/check-lock" <<'STUB'
#!/bin/bash
set -eu
marker=$1/bootstrap.complete
if [[ $2 == bootstrap ]]; then
    [[ ! -e $marker && ! -e /proc/self/fd/8 ]]
    exit
fi
# A separate open must conflict even without the inherited descriptor.
[[ /proc/self/fd/8 -ef $marker ]] || { echo 'missing marker lock descriptor after exec' >&2; exit 1; }
status=0
flock -n -E 42 "$marker" true 8<&- || status=$?
[[ $status == 42 ]] || { echo 'expected an exclusive marker lock conflict after exec' >&2; exit 1; }
flock -sn "$marker" true 8<&-
STUB

cat >"$bin/etcd" <<'STUB'
#!/bin/bash
set -eu
if [[ $# == 1 && $1 == --version ]]; then
    echo 'etcd Version: 3.7.5'
    exit
fi
while [[ $# != 0 ]]; do
    case $1 in
        --data-dir) dir=$2 ;;
        --name) name=$2 ;;
        --listen-client-urls) client=$2 ;;
        --listen-peer-urls) peer=$2 ;;
        --initial-cluster-state) state=$2 ;;
        --quota-backend-bytes) quota=$2 ;;
    esac
    shift 2
done
n=${name#voter}
[[ $dir == */voter-"$n" && $client == "http://127.0.0.1:$((2377 + 2*n))" &&
   $peer == "http://127.0.0.1:$((2378 + 2*n))" && $quota == 268435456 ]]
[[ $GOMAXPROCS == 2 && $GOMEMLIMIT == 384MiB && -z ${ETCD_DATA_DIR+x} ]]
case $state in
    new)
        "${0%/*}/check-lock" "${dir%/*}" bootstrap
        trap 'exit 0' TERM
        mkdir -m 700 -p "$dir/member/snap" "$dir/member/wal"
        echo index >"$dir/member/snap/db"
        echo wal >"$dir/member/wal/fake.wal"
        while :; do sleep 0.1; done
        ;;
    existing) "${0%/*}/check-lock" "${dir%/*}" existing; echo "strict $name" ;;
    *) exit 2 ;;
esac
STUB

cat >"$bin/etcdctl" <<'STUB'
#!/bin/bash
set -eu
if [[ $# == 1 && $1 == version ]]; then
    echo 'etcdctl version: 3.7.5'
    exit
fi
[[ $# == 5 &&
   $1 == --endpoints=http://127.0.0.1:2379,http://127.0.0.1:2381,http://127.0.0.1:2383 &&
   $4 == endpoint && $5 == health ]]
root=${0%/*}/../state
if [[ -f ${0%/*}/test-root ]]; then root=$(cat "${0%/*}/test-root"); fi
for n in 1 2 3; do [[ -s $root/voter-$n/member/wal/fake.wal ]]; done
STUB

cat >"$bin/forge-service" <<'STUB'
#!/bin/bash
set -eu
case $1 in
    prepare-member)
        dir=${!#}
        [[ -d $dir && -z ${FORGE_REQUIRE_EXISTING_STORE+x} && -z ${FORGE_LARGE_BLOBS+x} ]]
        index=index.v1.redb
        case $#:${2-} in
            2:*) [[ $dir != */large-state/* ]] ;;
            3:--large) [[ $dir == */large-state/* ]]; index=index.large.v1.redb ;;
            *) exit 1 ;;
        esac
        case ${dir##*-} in
            [456]) "${0%/*}/check-lock" "${dir%/*}" existing ;;
            *) "${0%/*}/check-lock" "${dir%/*}" bootstrap ;;
        esac
        [[ $dir != */partial-state/owner-5 && ! -e ${0%/*}/fail-owner-${dir##*-} ]] || exit 1
        : >"$dir/payload.v1.seg"
        echo mock-index >"$dir/$index"
        printf '%064d\n' "${dir##*-}"
        ;;
    quorum-init|quorum-init-large)
        case $1:$2 in
            quorum-init-large:*/large-state/quorum.conf) ;;
            quorum-init:*/large-state/quorum.conf|quorum-init-large:*) exit 1 ;;
        esac
        "${0%/*}/check-lock" "${2%/*}" existing
        [[ $# == 4 && $FORGE_MIRROR_ACKS == 2 && -z ${FORGE_FRONTEND_RAM_BYTES+x} &&
           $3 == 2379,2381,2383 && $4 == 19101,19102,19103 && ! -e $2 ]]
        echo mock-config >"$2"
        ;;
    quorum-pool)
        "${0%/*}/check-lock" "${2%/*}" existing
        [[ $# == 3 && -s $2 && $3 == 19000 && $FORGE_MIRROR_ACKS == 2 &&
           -z ${FORGE_INVENTORY_PORT+x} ]]
        if [[ $2 == */large-state/* ]]; then
            [[ $FORGE_CLUSTER_SPOOL_DIR == "${2%/*}/router-scratch" &&
               -d $FORGE_CLUSTER_SPOOL_DIR/worker-0 && -d $FORGE_CLUSTER_SPOOL_DIR/worker-1 &&
               $TOKIO_WORKER_THREADS == 2 && -z ${FORGE_FRONTEND_RAM_BYTES+x} &&
               -z ${FORGE_LARGE_BLOBS+x} ]]
        else
            [[ $FORGE_FRONTEND_RAM_BYTES == 33554432 && $FORGE_FRONTEND_RAM_ADMISSION == second-hit &&
               -z ${FORGE_CLUSTER_SPOOL_DIR+x} ]]
        fi
        echo 127.0.0.1:19000
        ;;
    quorum-status)
        "${0%/*}/check-lock" "${2%/*}" existing
        [[ -s $2 && $FORGE_MIRROR_ACKS == 2 ]]
        if [[ $2 == */large-state/* ]]; then
            cat "${0%/*}/large-status"
        else
            echo mock-status
        fi
        ;;
    quorum-health)
        [[ -s $2 && $FORGE_MIRROR_ACKS == 2 && -z ${FORGE_FRONTEND_RAM_BYTES+x} ]]
        echo mock-degraded-health
        exit 1
        ;;
    quorum-summary)
        "${0%/*}/check-lock" "${2%/*}" existing
        [[ $# == 2 && -s $2 && $FORGE_MIRROR_ACKS == 2 && -z ${FORGE_PREFILL_SOURCE+x} ]]
        echo mock-summary
        ;;
    quorum-capacity)
        [[ -s $2 && $FORGE_MIRROR_ACKS == 2 && -z ${FORGE_PREFILL_SOURCE+x} ]]
        echo mock-capacity
        ;;
    *)
        "${0%/*}/check-lock" "${1%/*}" existing
        [[ $# == 2 && -f $1/payload.v1.seg &&
           $FORGE_REQUIRE_EXISTING_STORE == 1 && $FORGE_MAX_BYTES == 1073741824 &&
           $FORGE_MAX_OBJECTS == 65536 && $FORGE_MAX_PARTS == 262144 &&
           $2 == 1910${1##*-} ]] || exit 1
        if [[ $1 == */large-state/* ]]; then
            [[ -s $1/index.large.v1.redb && $FORGE_LARGE_BLOBS == 1 &&
               $FORGE_LARGE_INVENTORY == 1 && $TOKIO_WORKER_THREADS == 2 &&
               -z ${FORGE_PREFILL_SOURCE+x} && -z ${FORGE_REUSE_GAPS+x} ]]
        else
            [[ -s $1/index.v1.redb && $FORGE_PREFILL_SOURCE == 1 && -z ${FORGE_LARGE_BLOBS+x} ]]
        fi
        echo 'strict owner'
        ;;
esac
STUB
chmod 700 "$bin/"*

run() { timeout --kill-after=2s 25s "$kit" "$root" "$bin" "$@"; }
refuses() {
    local diagnostic=$1
    shift
    if run "$@" >"$tmp/out" 2>"$tmp/err"; then
        printf 'unexpected success: %s\n' "$*" >&2
        exit 1
    fi
    grep -F -- "$diagnostic" "$tmp/err" >/dev/null
    [[ ! -s $tmp/out ]]
}

refuses 'owned mode-0700 directory' voter 1
[[ ! -e $root ]]
export ETCD_DATA_DIR=/unused FORGE_LARGE_BLOBS=1 FORGE_INVENTORY_PORT=9900
run bootstrap
refuses 'new state root' bootstrap
(
    exec 7<"$root/bootstrap.complete"
    flock -n 7
    for args in 'voter 1' 'owner 2' pool check summary enroll prepare-extra; do
        read -r -a role <<<"$args"
        refuses 'offline team copy is in progress' "${role[@]}" 7<&-
    done
    [[ ! -e $root/quorum.conf && ! -e $root/extra.claimed ]]
)
(
    exec 7<"$root/bootstrap.complete"
    flock -sn 7
    [[ $(run owner 2 7<&-) == 'strict owner' ]]
    exec 9<"$root"
    flock -n 9
    [[ $(run owner 2 7<&- 9<&-) == 'strict owner' ]]
    refuses 'enrollment already in progress' enroll 7<&- 9<&-
    [[ ! -e $root/quorum.conf ]]
)
[[ $(run voter 1) == 'strict voter1' ]]
[[ $(run owner 2) == 'strict owner' ]]
refuses 'owned mode-0700 directory' owner 4
[[ ! -e $root/owner-4 && ! -e $root/extra.claimed ]]
mv "$root/voter-3/member/wal/fake.wal" "$tmp/kept-wal"
refuses 'missing original WAL' voter 3
[[ ! -e $root/voter-3/member/wal/fake.wal ]]
mv "$tmp/kept-wal" "$root/voter-3/member/wal/fake.wal"

refuses 'missing original quorum.conf' pool
refuses 'missing original quorum.conf' prepare-extra
(
    exec 7<"$root/bootstrap.complete"
    flock -sn 7
    run enroll 7<&-
)
refuses 'quorum.conf already exists' enroll
[[ $(cat "$root/quorum.conf") == mock-config ]]
[[ $(run pool) == 127.0.0.1:19000 ]]
[[ $(run summary) == mock-summary ]]
refuses 'prepare-replacement requires SLOT 1 through 6' prepare-replacement 7
refuses 'installed data-volume requirement is missing' prepare-replacement 2
[[ -s $root/owner-2/index.v1.redb ]]
if run check >"$tmp/out"; then
    echo 'degraded health should return a failed check' >&2
    exit 1
fi
[[ $(cat "$tmp/out") == $'mock-status\nmock-degraded-health\nmock-capacity' ]]
flock -n "$root/bootstrap.complete" true
(
    exec 9<"$root"
    flock -n 9
    refuses 'another operator command owns the state root' prepare-extra 9<&-
    [[ ! -e $root/extra.claimed ]]
    flock -n "$root/bootstrap.complete" true
)

original=$root
root=$tmp/partial-state
cp -a -- "$original" "$root"
if run prepare-extra >"$tmp/out"; then
    echo 'partial extra provisioning should fail' >&2
    exit 1
fi
[[ -d $root/extra.claimed && ! -e $root/extra.complete && ! -d $root/owner-6 ]]
refuses 'additional owner triple is incomplete' owner 4
refuses 'preserve existing extra owner directory' prepare-extra
[[ ! -e $root/owner-5/index.v1.redb ]]
root=$original

(
    exec 7<"$root/bootstrap.complete"
    flock -sn 7
    [[ $(run prepare-extra 7<&-) == mock-status ]]
)
for slot in 4 5 6; do
    [[ $(run owner "$slot") == 'strict owner' ]]
    [[ $(run owner "$slot") == 'strict owner' ]]
done
refuses 'preserve existing extra owner directory' prepare-extra
[[ $(run pool) == 127.0.0.1:19000 ]]
mv "$root/owner-5/payload.v1.seg" "$tmp/kept-payload"
if run owner 5 >"$tmp/out"; then
    echo 'extra owner without its payload should fail strict reopen' >&2
    exit 1
fi
[[ ! -s $tmp/out && ! -e $root/owner-5/payload.v1.seg ]]
mv "$tmp/kept-payload" "$root/owner-5/payload.v1.seg"

mv "$root/bootstrap.complete" "$tmp/kept-marker"
ln -s "$tmp/kept-marker" "$root/bootstrap.complete"
refuses 'missing valid bootstrap completion marker' owner 2
root=$tmp/large-state
printf '%s\n' "$root" >"$bin/test-root"
cat >"$bin/large-status" <<'REPORT'
{"aborts":0,"acks":2,"actions":1,"destination":null,"generation":1,"groups":[[19101,19102,19103]],"objects":2,"repairs":0,"revision":11,"state":"active","weight":null,"worker_revision":null}
REPORT
cp "$bin/large-status" "$tmp/original-status"
FORGE_TEAM_PROFILE=large run bootstrap
grep -Fxq forge-team-cache-large-v1 "$root/bootstrap.complete"
for slot in 1 2 3; do
    [[ -s $root/owner-$slot/index.large.v1.redb && ! -e $root/owner-$slot/index.v1.redb ]]
    [[ $(run owner "$slot") == 'strict owner' ]]
done
run enroll
[[ $(run pool) == 127.0.0.1:19000 ]]
mv "$root/router-scratch/worker-1" "$tmp/kept-scratch"
ln -s "$tmp/kept-scratch" "$root/router-scratch/worker-1"
refuses 'owned mode-0700 directory' pool
rm -- "$root/router-scratch/worker-1"
mv "$tmp/kept-scratch" "$root/router-scratch/worker-1"
mv "$root/owner-2/index.large.v1.redb" "$tmp/kept-index"
refuses 'missing or mixed dedicated large owner pair' owner 2
[[ ! -e $root/owner-2/index.large.v1.redb && ! -e $root/owner-2/index.v1.redb ]]
mv "$tmp/kept-index" "$root/owner-2/index.large.v1.redb"
[[ $(run owner 2) == 'strict owner' && $(run pool) == 127.0.0.1:19000 ]]

# The copy takes the root then the marker exclusively. If it owns both,
# restarting any role must fail before it can open the state.
(
    exec 7<"$root/bootstrap.complete" 6<"$root"
    flock -n 6
    flock -n 7
    refuses 'offline team copy is in progress' owner 2 6<&- 7<&-
    refuses 'offline team copy is in progress' pool 6<&- 7<&-
    refuses 'offline team copy is in progress' prepare-extra 6<&- 7<&-
    [[ ! -e $root/extra.claimed ]]
)
private_index=$root/owner-2/index.large.v1.redb
mv "$private_index" "$tmp/large-index"
cp "$original/owner-2/index.v1.redb" "$root/owner-2/index.v1.redb"
refuses 'missing or mixed dedicated large owner pair' owner 2
cmp "$original/owner-2/index.v1.redb" "$root/owner-2/index.v1.redb"
[[ ! -e $private_index ]]
mv "$tmp/large-index" "$private_index"
refuses 'missing or mixed dedicated large owner pair' owner 2
rm "$root/owner-2/index.v1.redb"
[[ $(run owner 2) == 'strict owner' ]]

extra_unclaimed() {
    [[ ! -e $root/extra.claimed && ! -e $root/extra.complete && $(cat "$root/quorum.conf") == mock-config ]]
    local slot
    for slot in 4 5 6; do [[ ! -e $root/owner-$slot ]]; done
}

# A recovered root without its three local target directories still may
# refer to them in the catalog. Never provision replacements over that plan.
for placement in pending-unclaimed pending-claimed committed; do
    case $placement in
        pending-*)
            worker=null
            if [[ $placement == pending-claimed ]]; then worker=13; fi
            printf '{"aborts":0,"acks":2,"actions":1,"destination":[19104,19105,19106],"generation":1,"groups":[[19101,19102,19103]],"objects":2,"repairs":0,"revision":12,"state":"copying","weight":2,"worker_revision":%s}\n' "$worker" ;;
        committed)
            printf '%s\n' '{"aborts":0,"acks":2,"actions":1,"destination":null,"generation":2,"groups":[[19101,19102,19103],[19104,19105,19106]],"objects":2,"repairs":0,"revision":14,"state":"active","weight":null,"worker_revision":null}' ;;
    esac >"$bin/large-status"
    refuses 'requires the original active owner triple with no pending attempt' prepare-extra
    extra_unclaimed
done

# A failed catalog read leaves a fresh root eligible for the later retry.
rm "$bin/large-status"
refuses 'cannot confirm the large catalog placement' prepare-extra
extra_unclaimed
cp "$tmp/original-status" "$bin/large-status"

# Preserve a separately claimed large set if one create fails and keep
# the original owners available. No pin receipt or ready marker can appear.
large_root=$root
root=$tmp/partial/large-state
mkdir -m 700 "${root%/*}"
cp -a -- "$large_root" "$root"
: >"$bin/fail-owner-5"
if run prepare-extra >"$tmp/failed-extra"; then
    echo 'partial large extra provisioning should fail' >&2
    exit 1
fi
[[ -d $root/extra.claimed && ! -e $root/extra.complete && ! -e $root/owner-6 ]]
[[ -s $root/owner-4/index.large.v1.redb && ! -e $root/owner-5/index.large.v1.redb ]]
! grep -q '^slot=' "$tmp/failed-extra"
refuses 'additional owner triple is incomplete' owner 4
refuses 'preserve existing extra owner directory' prepare-extra
[[ $(run owner 2) == 'strict owner' && $(run pool) == 127.0.0.1:19000 ]]
rm "$bin/fail-owner-5"

root=$large_root
ln -s "$tmp/absent" "$root/owner-5"
refuses 'preserve existing extra owner directory' prepare-extra
[[ ! -e $root/extra.claimed && -L $root/owner-5 ]]
rm "$root/owner-5"
run prepare-extra >"$tmp/extra"
{
    cat "$tmp/original-status"
    for slot in 4 5 6; do printf 'slot=%s port=%s pin=%064d\n' "$slot" "$((19100 + slot))" "$slot"; done
} >"$tmp/expected-extra"
cmp "$tmp/extra" "$tmp/expected-extra"
grep -Fxq forge-team-cache-large-extra-v1 "$root/extra.complete"
for slot in 4 5 6; do
    [[ -s $root/owner-$slot/index.large.v1.redb && ! -e $root/owner-$slot/index.v1.redb ]]
    [[ $(run owner "$slot") == 'strict owner' ]]
done
refuses 'preserve existing extra owner directory' prepare-extra
cp "$root/extra.complete" "$tmp/large-complete"
printf '%s\n' forge-team-cache-extra-v1 >"$root/extra.complete"
refuses 'additional owner triple is incomplete' owner 4
cp "$tmp/large-complete" "$root/extra.complete"
[[ $(run owner 4) == 'strict owner' ]]
# A planted marker on the ordinary underlying filesystem cannot satisfy
# the mount check, including direct role starts that skip the installer.
root=$tmp/unmounted/forge-team-cache
mkdir -m 700 "${root%/*}"
id=2876102b-56af-4ad5-b35e-27d9d39d968a
policy=$bin/.forge-team-data-volume
printf '%s\n' "$id" >"$policy"
printf '%s\n' "$id" >"${root%/*}/.forge-team-data-volume"
for action in 'volume-check' bootstrap 'owner 2' 'voter 1' prepare-extra pool summary 'prepare-replacement 2'; do
    read -r -a args <<< "$action"
    refuses 'required data-volume mount is absent or cannot be verified' "${args[@]}"
    [[ ! -e $root ]]
done
cmp "$policy" "${root%/*}/.forge-team-data-volume"
rm "$policy"
refuses 'installed data-volume requirement is missing' bootstrap
[[ ! -e $root ]]
ln -s "${root%/*}/.forge-team-data-volume" "$policy"
refuses 'invalid installed data-volume requirement' owner 2
[[ ! -e $root ]]

bash "$(dirname -- "$kit")/test-owner-reuse-gaps.sh"
printf 'team kit offline checks passed\n'
