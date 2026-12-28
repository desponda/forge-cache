#!/usr/bin/env bash
# Classify the *tested merge*, never a moving branch or a truncated API list.
set -euo pipefail
export LC_ALL=C
[[ $# == 0 ]] || exit 2
tests=(tests-{1..10})
full=(native "${tests[@]}" guest-unit guest-tools examples service-contracts bazel-smoke bazel-cluster bazel-recovery voter-reclaim voter-sweep voter-owner-loss)
emit() {
    printf '%s\n' "$@" | jq -Rsc 'split("\n")[:-1]'
}
fallback() {
    echo 'Using complete Linux verification' >&2
    emit "${full[@]}"
    exit 0
}

[[ ${GITHUB_EVENT_NAME:-} == pull_request &&
   ${BASE_SHA:-} =~ ^[0-9a-f]{40}$ &&
   ${GITHUB_SHA:-} =~ ^[0-9a-f]{40}$ ]] || fallback
parents=$(git rev-list -1 --parents HEAD) || fallback
[[ $parents =~ ^$GITHUB_SHA" "$BASE_SHA" "[0-9a-f]{40}$ ]] || fallback
changes=$(mktemp)
trap 'rm -f "$changes"' EXIT
git diff --name-only -z --no-renames --ignore-submodules=none "$BASE_SHA" HEAD -- >"$changes" || fallback
[[ -s $changes ]] || fallback

selected=(native)
while IFS= read -r -d '' path; do
    case $path in
        # Shared support is imported by service binaries and replay examples.
        native/tests/support/*|native/service/tests/support/*|native/service/tests/telemetry/*) fallback ;;
        # Voter, process and gate helpers are shared across service harnesses and tools.
        native/service/tests/quorum_large_loss/voters.rs|native/service/tests/replace_recovery/gate.rs|native/service/examples/forge-verify/process.rs|native/service/examples/forge-verify/operator/rpc.rs) fallback ;;
        test/try-forge/large-team/*) selected+=(guest-tools) ;;
        README.md|docs/*.md|native/tests/*|native/examples/*|deploy/team/*|test/try-forge/*|test/team-entry/*) ;;
        native/service/tests/quorum_pool.rs|native/service/tests/quorum_pool/*) selected+=("${tests[@]}" guest-tools voter-reclaim voter-sweep voter-owner-loss) ;;
        test/guest/owner-address.rs) selected+=(guest-unit voter-reclaim voter-sweep voter-owner-loss) ;;
        native/service/tests/*) selected+=("${tests[@]}" guest-tools) ;;
        test/guest/quorum/*|test/guest/quorum-growth/*|test/guest/growth-trials/*|test/k3s/traffic/*|deploy/helm/*)
            selected+=(guest-tools) ;;
        scripts/linux-smoke.sh|scripts/test-linux-smoke.sh) selected+=(bazel-smoke) ;;
        test/team-workspace/*) selected+=(bazel-smoke bazel-recovery) ;;
        *) fallback ;;
    esac
done <"$changes"
emit "${selected[@]}" | jq -c 'unique'
