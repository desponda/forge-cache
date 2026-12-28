#!/usr/bin/env bash
# Run a selected pair of opt-in loopback drills on a fresh Linux AMD64 worker.
set -euo pipefail
umask 077
[[ $# -le 1 ]] || exit 2
suite=${1-loss}
case $suite in
    loss|voter-reclaim|voter-sweep|voter-owner-loss) ;;
    *) echo "Unknown voter suite: $suite" >&2; exit 2 ;;
esac
[[ $(uname -sm) == 'Linux x86_64' && ${RUNNER_TEMP:-} == /* ]] ||
    { echo 'Expected Linux AMD64 and absolute RUNNER_TEMP' >&2; exit 2; }

work=$(mktemp -d "$RUNNER_TEMP/voter-loss.XXXXXXXX")
session=
# Voters, pool workers and owners can each have their own process group.
# They remain in the harness session. Killing leftovers also fails the run.
close_session() {
    local status=0
    if pkill -KILL -s "$session"; then
        echo 'Terminated leftover voter trial processes' >&2
        status=1
    else
        [[ $? == 1 ]] || status=1
    fi
    session=
    return "$status"
}
cleanup() {
    local status=$?
    trap - EXIT
    trap '' HUP INT TERM
    if [[ -n $session ]]; then
        # Interrupted in wait, possibly before the child entered setsid.
        kill -KILL "$session" 2>/dev/null || :
        wait "$session" 2>/dev/null || :
        close_session || status=1
    fi
    rm -rf -- "$work" || status=1
    exit "$status"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# Official etcd release v3.7.5. Pin the object generation and the digest
# published in https://github.com/etcd-io/etcd/releases/download/v3.7.5/SHA256SUMS
name=etcd-v3.7.5-linux-amd64
bytes=23996548
digest=c94423a71b2fd7ce4f291968ae7d7bc76194ee16b99d2d8a83001f25f64712b4
(
    cd "$work"
    ulimit -f 24576
    curl --disable --fail --silent --show-error --proto '=https' --connect-timeout 10 --max-time 30 \
        --max-filesize "$bytes" -o archive.tar.gz \
        "https://storage.googleapis.com/etcd/v3.7.5/$name.tar.gz?generation=1797381270053974"
    [[ $(wc -c <archive.tar.gz) -eq $bytes ]] || exit 1
    printf '%s  archive.tar.gz\n' "$digest" | sha256sum --check -
    tar -xzf archive.tar.gz --strip-components=1 --no-same-owner --no-same-permissions \
        "$name/etcd" "$name/etcdctl"
    for tool in etcd etcdctl; do
        [[ -f $tool && ! -L $tool && -x $tool ]] || exit 1
    done
    server=$(timeout -k 1 5 env -i PATH=/usr/bin:/bin ./etcd --version)
    client=$(timeout -k 1 5 env -i PATH=/usr/bin:/bin ./etcdctl version)
    [[ ${server%%$'\n'*} == 'etcd Version: 3.7.5' &&
       ${client%%$'\n'*} == 'etcdctl version: 3.7.5' ]] || exit 1
)

# Resolve a single harness through Cargo, even if the shard assignment
# changes. Never select a stale executable by globbing the target directory.
harness=$(cargo test --locked --offline --manifest-path native/service/Cargo.toml \
    --test quorum_pool --no-run --message-format=json |
    jq -ers '[.[] | select(.reason == "compiler-artifact" and .profile.test and
              .target.name == "quorum_pool" and .target.kind == ["test"]) | .executable]
              | select(length == 1) | .[0]')
[[ $harness == /* && -f $harness && -x $harness ]] || exit 1

# Bound individual files, allowing room for the voters' preallocated WAL.
ulimit -c 0
ulimit -f 131072

run_case() {
    local name=$1 deadline=$2 status=0
    setsid timeout --foreground -k 5 "$deadline" env -i PATH=/usr/bin:/bin TMPDIR="$work" \
        FORGE_TEST_ETCD="$work/etcd" FORGE_TEST_ETCDCTL="$work/etcdctl" \
        "$harness" --ignored --exact "$name" --test-threads=1 >"$work/result" 2>&1 &
    session=$!
    wait "$session" || status=$?
    close_session || status=1
    head -c 65536 "$work/result"
    if (( status != 0 )) || [[ $(wc -c <"$work/result") -gt 65536 ]]; then
        echo "Voter test failed or exceeded the output limit ($status): $name" >&2
        return 1
    fi
    # libtest also succeeds with zero matching tests. Reject a partial,
    # duplicated or contradictory transcript even when the process exited 0.
    LC_ALL=C awk -v name="$name" '
        /^$/ { next }
        $0 == "running 1 test" && stage == 0 { stage = 1; next }
        $0 == "test " name " ... ok" && stage == 1 { stage = 2; next }
        /^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; [0-9]+ filtered out; finished in [0-9]+[.][0-9]+s$/ && stage == 2 {
            stage = 3; next
        }
        { bad = 1 }
        END { exit (bad || stage != 3) }
    ' "$work/result"
}

case $suite in
    loss)
        run_case strict::three_acks_survive_worker_loss_and_cold_reopen 130
        run_case quorum_pool_rolling_loss_preserves_the_listener_and_exact_receipts 130
        ;;
    voter-owner-loss)
        run_case replace::strict::strict_standard_loss_refuses_new_owner 130
        run_case deferred_cut::deferred_download_finishes_exactly_after_its_owner_is_lost_after_progress 130
        ;;
    voter-reclaim)
        run_case reclaim::rolling_reclaim_trims_only_moved_copies_and_preserves_catalog_and_service 160
        run_case reclaim_refusal::quorum_reclaim_refuses_without_current_replica_proof 160
        ;;
    voter-sweep)
        run_case retired_disk::sweep_refusals_preserve_bytes_and_retired_digest_can_be_republished 160
        run_case large_turnover::sweep::large_sweep_reuses_interior_space_after_strict_reopen 250
        ;;
esac
