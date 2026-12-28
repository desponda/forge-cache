#!/usr/bin/env bash
# Exercise the actual merge classifier and required check without a hosted runner.
set -euo pipefail
[[ -z ${VERIFY_TEST_ACTIVE:-} ]] || exit 1
export VERIFY_TEST_ACTIVE=1
repo=$(pwd -P)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
full=(native tests-{1..10} guest-unit guest-tools examples service-contracts bazel-smoke bazel-cluster bazel-recovery voter-reclaim voter-sweep voter-owner-loss)
fail() { echo "$*" >&2; exit 1; }

# Unknown arguments must be rejected before fetching anything.
printf '#!/bin/sh\nexit 42\n' >"$tmp/cargo"
chmod +x "$tmp/cargo"
dispatch() {
    local expected=$1 rc=0
    shift
    PATH="$tmp:$PATH" bash scripts/verify-linux.sh "$@" 2>"$tmp/err" || rc=$?
    [[ $rc == "$expected" ]] || fail "unexpected dispatch status $rc for $*"
}
dispatch 2
dispatch 2 native extra
dispatch 2 --help
for suite in '' tests-0 tests-01 tests-11 bazel typo; do dispatch 2 "$suite"; done
for suite in "${full[@]}"; do dispatch 42 "$suite"; done

# Stop at the first subsequent build. A successful zero-test invocation must
# fail before that point, even when the Cargo command itself returns zero.
cat >"$tmp/cargo" <<'MOCK'
#!/bin/sh
case $1 in
    fetch) ;;
    run) case "$*" in *"/example-guard/Cargo.toml "*) ;; *) exit 42 ;; esac ;;
    test)
        case "$*" in
            *"--exact expandcli::rolling_expand_cli_converges_eight_to_nineteen_with_retry --test-threads=1")
                echo "$WIDE_RESULT"; exit "${WIDE_STATUS:-0}" ;;
            "test --locked --offline --manifest-path native/service/Cargo.toml --test disposable_edges -- --ignored --exact expandcli::cycle_witness::typed_cycle_route_witness_checks_live_media_and_restore --test-threads=1")
                echo "$CYCLE_RESULT"; exit "${CYCLE_STATUS:-0}" ;;
            *) echo "$FILTER_RESULT"; exit "${FILTER_STATUS:-0}" ;;
        esac
        ;;
    *) exit 42 ;;
esac
MOCK
FILTER_RESULT='running 0 tests' dispatch 1 guest-tools
FILTER_RESULT='test tests::verify_owner_is_unavailable_without_guest_lab ... ok' dispatch 42 guest-tools

# Isolate the additional wide invocations from default Cargo builds.
(
    mkdir -p "$tmp/cycle"/{scripts,test/ci}
    cp scripts/verify-linux.sh "$tmp/cycle/scripts/"
    cp test/ci/examples.sh "$tmp/cycle/test/ci/"
    cd "$tmp/cycle"
    printf '%s\n' 'exit 0' >test/ci/service.sh
    cat >"$tmp/timeout" <<'MOCK'
#!/bin/sh
[ "$1" = "--kill-after=15s" ] || exit 41
case "$*" in
    *"--exact expandcli::cycle_witness::typed_cycle_route_witness_checks_live_media_and_restore --test-threads=1")
        [ "$2" = "180s" ] || exit 41 ;;
    *) [ "$2" = "330s" ] || exit 41 ;;
esac
shift 2
exec "$@"
MOCK
    chmod +x "$tmp/timeout"
    success='test large_rolling::cycle::mixed_turnover_max ... ok'
    wide='test expandcli::rolling_expand_cli_converges_eight_to_nineteen_with_retry ... ok'
    FILTER_RESULT='running 0 tests' dispatch 1 tests-3
    FILTER_RESULT='test large_rolling::cycle::mixed_turnover ... ok' dispatch 1 tests-3
    FILTER_RESULT="$success"$'\n'"$success" dispatch 1 tests-3
    FILTER_RESULT="$success" FILTER_STATUS=1 dispatch 1 tests-3
    FILTER_RESULT="$success" WIDE_RESULT='running 0 tests' dispatch 1 tests-3
    FILTER_RESULT="$success" WIDE_RESULT="$success" dispatch 1 tests-3
    FILTER_RESULT="$success" WIDE_RESULT="$wide"$'
'"$wide" dispatch 1 tests-3
    FILTER_RESULT="$success" WIDE_RESULT="$wide" WIDE_STATUS=124 dispatch 124 tests-3
    cycle='test expandcli::cycle_witness::typed_cycle_route_witness_checks_live_media_and_restore ... ok'
    FILTER_RESULT="$success" WIDE_RESULT="$wide" CYCLE_RESULT='running 0 tests' dispatch 1 tests-3
    FILTER_RESULT="$success" WIDE_RESULT="$wide" CYCLE_RESULT="$wide" dispatch 1 tests-3
    FILTER_RESULT="$success" WIDE_RESULT="$wide" CYCLE_RESULT="$cycle"$'\n'"$cycle" dispatch 1 tests-3
    FILTER_RESULT="$success" WIDE_RESULT="$wide" CYCLE_RESULT="$cycle" CYCLE_STATUS=124 dispatch 124 tests-3
    FILTER_RESULT="$success" WIDE_RESULT="$wide" CYCLE_RESULT="$cycle" CYCLE_STATUS=101 dispatch 101 tests-3
    FILTER_RESULT="$success" WIDE_RESULT="$wide" CYCLE_RESULT="$cycle" dispatch 0 tests-3
    printf '%s\n' 'touch voter-controls-ran' >test/ci/voter-loss-test.sh
    printf '%s\n' 'test -f voter-controls-ran && touch voter-drills-ran' >test/ci/voter-loss.sh
    test ! -e voter-controls-ran && test ! -e voter-drills-ran
    FILTER_RESULT='running 0 tests' dispatch 0 tests-4
    test -f voter-controls-ran && test -f voter-drills-ran
    printf '%s\n' 'exit 37' >test/ci/voter-loss.sh
    FILTER_RESULT='running 0 tests' dispatch 37 tests-4
    # The dedicated lane skips the default shard and invokes just its suite.
    printf '%s\n' 'exit 38' >test/ci/service.sh
    printf '%s\n' 'exit 39' >test/ci/voter-loss-test.sh
    printf '%s\n' '[[ $# == 1 && $1 == voter-owner-loss ]]' >test/ci/voter-loss.sh
    dispatch 0 voter-owner-loss
    printf '%s\n' 'exit 37' >>test/ci/voter-loss.sh
    dispatch 37 voter-owner-loss
) >/dev/null

cd "$tmp"
git init -q
git config user.name fixture
git config user.email fixture@example.invalid
mkdir -p native/service/src
echo data >native/service/src/lib.rs
git add .
git commit -qm base
export BASE_SHA=$(git rev-parse HEAD) GITHUB_EVENT_NAME=pull_request
merge() {
    git add .
    local tree topic
    tree=$(git write-tree)
    topic=$(git commit-tree "$tree" -p "$BASE_SHA" -m topic)
    GITHUB_SHA=$(git commit-tree "$tree" -p "$BASE_SHA" -p "$topic" -m merge)
    export GITHUB_SHA
    git update-ref HEAD "$GITHUB_SHA"
}
expect() {
    local result expected
    result=$(bash "$repo/scripts/verify-plan.sh")
    expected=$(printf '%s\n' "$@" | jq -Rsc 'split("\n")[:-1] | sort')
    [[ $(jq -c sort <<< "$result") == "$expected" ]] || fail "got $result expected $expected"
}
merge
expect "${full[@]}"  # Empty diff
# Exercise each harness dependency in a merge with exactly one changed path.
single_path() {
    local path=$1
    shift
    mkdir -p "$(dirname "$path")"
    touch "$path"
    merge
    [[ $(git diff --name-only "$BASE_SHA" HEAD) == "$path" ]]
    expect "$@"
    rm "$path"
}
for path in native/service/tests/quorum_pool.rs \
    native/service/tests/quorum_pool/replace/strict.rs \
    native/service/tests/quorum_pool/deferred_cut.rs; do
    single_path "$path" native guest-tools tests-{1..10} voter-reclaim voter-sweep voter-owner-loss
done
single_path test/ci/voter-loss.sh "${full[@]}"
for path in \
    native/service/tests/quorum_large_loss/voters.rs \
    native/service/tests/replace_recovery/gate.rs \
    native/service/tests/support/mod.rs \
    native/service/tests/support/full_pipe.rs \
    native/service/examples/forge-verify/process.rs \
    native/service/examples/forge-verify/operator/rpc.rs; do
    single_path "$path" "${full[@]}"
done
mkdir -p docs test/team-workspace deploy/helm
touch 'docs/a guide.md'
merge
expect native
GITHUB_EVENT_NAME=workflow_dispatch expect "${full[@]}"
GITHUB_EVENT_NAME=push expect "${full[@]}"
BASE_SHA=$GITHUB_SHA expect "${full[@]}"
GITHUB_SHA=$BASE_SHA expect "${full[@]}"
git() { if [[ $1 == diff ]]; then printf 'README.md\0'; return 1; fi; command git "$@"; }
export -f git
expect "${full[@]}"
unset -f git
for path in native/tests/support/cas_dir.rs native/service/tests/support/mod.rs native/service/tests/telemetry/http.rs; do
    mkdir -p "$(dirname "$path")"
    touch "$path"
    merge
    expect "${full[@]}"
    rm "$path"
done
# Pressure scripts and owner changes must both exercise the real Bazel trial.
mkdir -p test/disposable-cache native/service/src/store
for path in test/disposable-cache/rolling-pressure.sh native/service/src/store/retention.rs; do
    touch "$path"
    merge
    expect "${full[@]}"
    rm "$path"
done
mkdir -p test/try-forge/large-team
touch test/try-forge/large-team/run.sh
merge
expect native guest-tools
rm test/try-forge/large-team/run.sh
touch test/team-workspace/run.sh deploy/helm/values.yaml
merge
expect native bazel-smoke bazel-recovery guest-tools
mkdir -p native/service/tests
touch native/service/tests/sample.rs
merge
expect native bazel-smoke bazel-recovery guest-tools tests-{1..10}
mkdir -p native/service/tests/quorum_pool
touch native/service/tests/quorum_pool/reclaim_refusal.rs
merge
expect native bazel-smoke bazel-recovery guest-tools tests-{1..10} voter-reclaim voter-sweep voter-owner-loss
rm native/service/tests/quorum_pool/reclaim_refusal.rs
mkdir -p test/guest
touch test/guest/owner-address.rs
merge
expect native bazel-smoke bazel-recovery guest-tools guest-unit tests-{1..10} voter-reclaim voter-sweep voter-owner-loss
rm test/guest/owner-address.rs
mv native/service/src/lib.rs docs/copied.md
merge
expect "${full[@]}"  # Rename retains the deleted source path
mv docs/copied.md native/service/src/lib.rs
touch $'unknown\nREADME.md'
merge
expect "${full[@]}"

# Execute the exact final step against complete, stale and missing receipts.
workflow=$repo/.github/workflows/verify.yml
sed -n '/^  verify:$/,/^  release:$/p' "$workflow" | sed -n '/^          jq /,/^          .*RESULTS"/p' >gate.sh
test -s gate.sh
for suite in "${full[@]}"; do
    grep -Fqx "      $suite: \${{ steps.done.outputs.$suite }}" "$workflow"
done
results=$(jq -cn --args '{plan:{result:"success",outputs:{suites:($ARGS.positional|tojson)}},
  linux:{result:"success",outputs:($ARGS.positional|map({key:.,value:env.GITHUB_SHA})|from_entries)}}' "${full[@]}")
RESULTS=$results bash gate.sh
RESULTS=$(jq -c '.plan.outputs.suites="[\"native\"]" | .linux.outputs={native:env.GITHUB_SHA}' <<< "$results") bash gate.sh
for edit in '.plan.result="failure"' '.linux.result="failure"' '.linux.result="cancelled"' \
    '.linux.result="skipped"' 'del(.linux.outputs.examples)' 'del(.linux.outputs["voter-reclaim"])' \
    'del(.linux.outputs["voter-owner-loss"])' '.linux.outputs["voter-owner-loss"]="stale"' \
    '.linux.outputs["voter-sweep"]="stale"' '.linux.outputs.native="stale"' \
    '.plan.outputs.suites="[]" | .linux.outputs={}'; do
    if RESULTS=$(jq -c "$edit" <<< "$results") bash gate.sh; then fail "accepted $edit"; fi
done
echo 'Verification plan, dispatch and gate checks passed'
