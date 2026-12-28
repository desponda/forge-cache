#!/usr/bin/env bash
# Exercise the verifier without downloading tools or building the service.
set -euo pipefail
fixture=$(mktemp -d)
trap 'rm -rf -- "$fixture"' EXIT
mkdir "$fixture/bin" "$fixture/tmp"
real_timeout=$(command -v timeout)
export real_timeout
export fixture RUNNER_TEMP="$fixture/tmp" PATH="$fixture/bin:$PATH"

cat >"$fixture/bin/mock" <<'MOCK'
#!/usr/bin/env bash
set -euo pipefail
case ${0##*/} in
    curl)
        [[ $* == *'--max-filesize 23996548 '* ]] || exit 1
        bytes=23996548
        case $scenario in
            absent) exit 22 ;;
            short) bytes=1 ;;
            overflow) bytes=23996549 ;;
        esac
        dd if=/dev/null of=archive.tar.gz bs=1 seek="$bytes" count=0 2>/dev/null
        ;;
    sha256sum)
        grep -Fxq 'c94423a71b2fd7ce4f291968ae7d7bc76194ee16b99d2d8a83001f25f64712b4  archive.tar.gz'
        [[ $scenario != checksum ]] || exit 1
        touch verified
        ;;
    tar)
        [[ -f verified && $* == *'etcd-v3.7.5-linux-amd64/etcd etcd-v3.7.5-linux-amd64/etcdctl' ]] || exit 1
        printf '#!/bin/sh\necho "etcd Version: 3.7.5"\n' >etcd
        chmod +x etcd
        [[ $scenario != missing ]] || exit 0
        version=3.7.5
        if [[ $scenario == wrong-version ]]; then version=3.7.4; fi
        printf '#!/bin/sh\necho "etcdctl version: %s"\n' "$version" >etcdctl
        chmod +x etcdctl
        ;;
    timeout)
        if [[ $1 == --foreground ]]; then
            [[ $2 == -k && $3 == 5 ]]
            echo "$4" >>"$fixture/deadlines"
        fi
        exec "$real_timeout" "$@"
        ;;
    cargo)
        [[ $scenario != no-harness ]] || exit 0
        jq -nc --arg exe "$fixture/harness" '{reason:"compiler-artifact",profile:{test:true},
            target:{name:"quorum_pool",kind:["test"]},executable:$exe}'
        ;;
    *) exit 2 ;;
esac
MOCK
chmod +x "$fixture/bin/mock"
for name in curl sha256sum tar cargo timeout; do ln -s mock "$fixture/bin/$name"; done

cat >"$fixture/harness" <<'MOCK'
#!/usr/bin/env bash
set -euo pipefail
[[ $1 == --ignored && $2 == --exact && $4 == --test-threads=1 && $# == 4 ]] || exit 1
[[ $FORGE_TEST_ETCD == "$TMPDIR/etcd" && $FORGE_TEST_ETCDCTL == "$TMPDIR/etcdctl" ]] || exit 1
base=${0%/*}
number=$(( $(wc -l <"$base/invocations") + 1 ))
expected=$(sed -n "${number}p" "$base/expected")
[[ $3 == "$expected" ]]
echo "$3" >>"$base/invocations"
scenario=$(<"$base/scenario")
if [[ $scenario == zero ]]; then echo 'running 0 tests'; exit 0; fi
echo 'running 1 test'
if [[ $scenario == wrong-name ]]; then echo 'test other ... ok'; exit 0; fi
echo "test $3 ... ok"
case $scenario in
    duplicate) echo "test $3 ... ok" ;;
    truncated) exit 0 ;;
    aborted) kill -TERM "$$" ;;
    failed) echo 'test result: FAILED.' ;;
esac
echo 'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 72 filtered out; finished in 1.00s'
if [[ $scenario == late-error && $number == 2 ]]; then exit 7; fi
if [[ $scenario == leftover ]]; then
    # Escape the harness process group, but stay in its session.
    set -m
    sleep 8 </dev/null >/dev/null 2>&1 &
    echo "$!" >"$base/leftover"
fi
if [[ $scenario == deadline ]]; then exit 124; fi
if [[ $scenario == long-output ]]; then head -c 65537 /dev/zero; fi
MOCK
chmod +x "$fixture/harness"
export scenario
printf '%s\n' strict::three_acks_survive_worker_loss_and_cold_reopen \
    quorum_pool_rolling_loss_preserves_the_listener_and_exact_receipts >"$fixture/expected"
for scenario in valid absent short overflow checksum missing wrong-version no-harness \
        zero wrong-name duplicate truncated aborted failed deadline long-output leftover late-error; do
    echo "$scenario" >"$fixture/scenario"
    : >"$fixture/invocations"
    : >"$fixture/deadlines"
    status=0
    bash test/ci/voter-loss.sh >"$fixture/log" 2>&1 || status=$?
    if [[ $scenario == valid ]]; then
        [[ $status == 0 ]] || { cat "$fixture/log" >&2; exit 1; }
    else
        [[ $status != 0 ]] || { echo "Unexpected pass for $scenario" >&2; exit 1; }
    fi
    case $scenario in
        valid|late-error) expected=2 ;;
        leftover)
            expected=1
            grep -Fxq 'Terminated leftover voter trial processes' "$fixture/log"
            ;;
        zero|wrong-name|duplicate|truncated|aborted|failed|deadline|long-output) expected=1 ;;
        *) expected=0 ;;
    esac
    [[ $(wc -l <"$fixture/invocations") -eq $expected ]] ||
        { echo "Unexpected launch count for $scenario" >&2; exit 1; }
    [[ -z $(ls -A "$fixture/tmp") ]] || exit 1
    awk '$0 != 130 { exit 1 }' "$fixture/deadlines"
done
# Verify each dedicated suite independently of the production mapping.
check_suite() {
    local suite=$1 first=$2 second=$3 first_deadline=$4 second_deadline=$5 status expected
    printf '%s\n' "$first" "$second" >"$fixture/expected"
    for scenario in valid wrong-name late-error; do
        echo "$scenario" >"$fixture/scenario"
        : >"$fixture/invocations"
        : >"$fixture/deadlines"
        status=0
        bash test/ci/voter-loss.sh "$suite" >"$fixture/log" 2>&1 || status=$?
        expected=2
        case $scenario in
            valid) [[ $status == 0 ]] ;;
            wrong-name) [[ $status != 0 ]]; expected=1 ;;
            late-error) [[ $status != 0 ]] ;;
        esac
        head -n "$expected" "$fixture/expected" | cmp - "$fixture/invocations"
        printf '%s\n%s\n' "$first_deadline" "$second_deadline" | head -n "$expected" | cmp - "$fixture/deadlines"
        [[ -z $(ls -A "$fixture/tmp") ]]
    done
}

check_suite voter-reclaim \
    reclaim::rolling_reclaim_trims_only_moved_copies_and_preserves_catalog_and_service \
    reclaim_refusal::quorum_reclaim_refuses_without_current_replica_proof 160 160
check_suite voter-sweep \
    retired_disk::sweep_refusals_preserve_bytes_and_retired_digest_can_be_republished \
    large_turnover::sweep::large_sweep_reuses_interior_space_after_strict_reopen 160 250
check_suite voter-owner-loss \
    replace::strict::strict_standard_loss_refuses_new_owner \
    deferred_cut::deferred_download_finishes_exactly_after_its_owner_is_lost_after_progress 130 130
echo 'Voter verification controls passed'
