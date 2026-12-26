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
        trap 'exit 0' TERM
        mkdir -m 700 -p "$dir/member/snap" "$dir/member/wal"
        echo index >"$dir/member/snap/db"
        echo wal >"$dir/member/wal/fake.wal"
        while :; do sleep 0.1; done
        ;;
    existing) echo "strict $name" ;;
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
for n in 1 2 3; do [[ -s $root/voter-$n/member/wal/fake.wal ]]; done
STUB

cat >"$bin/forge-service" <<'STUB'
#!/bin/bash
set -eu
case $1 in
    prepare-member)
        [[ $# == 2 && -d $2 && -z ${FORGE_REQUIRE_EXISTING_STORE+x} ]]
        [[ $2 != */partial-state/owner-5 ]] || exit 1
        : >"$2/payload.v1.seg"
        echo mock-index >"$2/index.v1.redb"
        printf '%064d\n' 1
        ;;
    quorum-init)
        [[ $# == 4 && $FORGE_MIRROR_ACKS == 2 && -z ${FORGE_FRONTEND_RAM_BYTES+x} &&
           $3 == 2379,2381,2383 && $4 == 19101,19102,19103 && ! -e $2 ]]
        echo mock-config >"$2"
        ;;
    quorum-pool)
        [[ $# == 3 && -s $2 && $3 == 19000 && $FORGE_MIRROR_ACKS == 2 &&
           $FORGE_FRONTEND_RAM_BYTES == 33554432 && $FORGE_FRONTEND_RAM_ADMISSION == second-hit &&
           -z ${FORGE_INVENTORY_PORT+x} ]]
        echo 127.0.0.1:19000
        ;;
    quorum-status) [[ -s $2 && $FORGE_MIRROR_ACKS == 2 ]]; echo mock-status ;;
    quorum-health)
        [[ -s $2 && $FORGE_MIRROR_ACKS == 2 && -z ${FORGE_FRONTEND_RAM_BYTES+x} ]]
        echo mock-degraded-health
        exit 1
        ;;
    quorum-capacity)
        [[ -s $2 && $FORGE_MIRROR_ACKS == 2 && -z ${FORGE_PREFILL_SOURCE+x} ]]
        echo mock-capacity
        ;;
    *)
        [[ $# == 2 && -s $1/index.v1.redb && -f $1/payload.v1.seg &&
           $FORGE_REQUIRE_EXISTING_STORE == 1 && $FORGE_PREFILL_SOURCE == 1 && $FORGE_MAX_BYTES == 1073741824 &&
           $FORGE_MAX_OBJECTS == 65536 && $FORGE_MAX_PARTS == 262144 &&
           -z ${FORGE_LARGE_BLOBS+x} && $2 == 1910${1##*-} ]]
        echo 'strict owner'
        ;;
esac
STUB
chmod 700 "$bin/"*

run() { "$kit" "$root" "$bin" "$@"; }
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
run enroll
refuses 'quorum.conf already exists' enroll
[[ $(cat "$root/quorum.conf") == mock-config ]]
[[ $(run pool) == 127.0.0.1:19000 ]]
if run check >"$tmp/out"; then
    echo 'degraded health should return a failed check' >&2
    exit 1
fi
[[ $(cat "$tmp/out") == $'mock-status\nmock-degraded-health\nmock-capacity' ]]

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

[[ $(run prepare-extra) == mock-status ]]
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
bash "$(dirname -- "$kit")/test-owner-reuse-gaps.sh"
printf 'team kit offline checks passed\n'
