#!/usr/bin/env bash
# Run from the repository root on a fresh Linux runner. Cargo's target
# directories stay local to the job, including the guest-lab builds.
set -euo pipefail

native() {
    # Populate locked Cargo caches for offline verification
    cargo fetch --locked --manifest-path native/Cargo.toml
    cargo fetch --locked --manifest-path native/service/Cargo.toml

    # Capacity planning arithmetic
    cargo test --locked --manifest-path native/Cargo.toml --no-default-features --example capacity

    # Repository documentation and configuration contracts
    cargo test --locked --offline --manifest-path native/Cargo.toml --no-default-features --example repo-checks
    cargo run --locked --offline --manifest-path native/Cargo.toml --no-default-features --example repo-checks

    # Check the Linux trial and persistent service launchers
    sh test/try-forge/smoke.sh
    bash deploy/team/test-kit.sh
    bash test/team-cache/test-recovery-check.sh | grep -Fx FORGE_STANDARD_RECOVERY_CONTROLS_PASS
    sh test/team-entry/smoke.sh

    # Verify the service image fixtures and render the chart offline
    opts=(--locked --offline --manifest-path native/Cargo.toml --no-default-features)
    cargo test "${opts[@]}" --example service-context --example service-image --example helm-check
    cargo run "${opts[@]}" --example service-context
    cargo run "${opts[@]}" --example service-image -- --self-test
    helm version
    cargo run "${opts[@]}" --example helm-check -- chart

    # Native storage compatibility
    cd native
    rustc --version
    # The reference suite includes native_replay and builds forge-cas for it.
    cargo test --locked --offline --features reference
    cargo test --locked --no-default-features --example bazel-http
    cargo build --locked --no-default-features --example bazel-http
    cargo run --release --locked --no-default-features --example chunk_bench
    cargo test --locked --offline --no-default-features
}

bazel_replay() {
    local suite=$1
    : "${RUNNER_TEMP:?set RUNNER_TEMP to a private temporary directory}"
    df -Pk "$RUNNER_TEMP"
    if [[ $suite == bazel-smoke ]]; then
        cargo fetch --locked --manifest-path native/Cargo.toml
        cargo build --manifest-path native/Cargo.toml --locked --offline --no-default-features --example bazel-http
    fi
    cargo build --locked --offline --manifest-path native/service/Cargo.toml --bin forge-service --example bazel-evidence
    curl -fsSL https://releases.bazel.build/7.6.1/release/bazel-7.6.1-linux-x86_64 -o "$RUNNER_TEMP/bazel"
    echo "ac6249d1192aea9feaf49dfee2ab50c38cee2454b00cf29bbec985a11795c025  $RUNNER_TEMP/bazel" | sha256sum -c -
    chmod +x "$RUNNER_TEMP/bazel"
    replay=(native/service/target/debug/examples/bazel-evidence run native/service/target/debug/forge-service "$RUNNER_TEMP/bazel")
    case $suite in
        bazel-smoke)
            bash test/team-workspace/test-diagnostics.sh
            bash test/team-workspace/migration-checks-test.sh
            bash scripts/test-linux-smoke.sh
            PATH="$RUNNER_TEMP:$PATH" bash scripts/linux-smoke.sh --http
            PATH="$RUNNER_TEMP:$PATH" bash scripts/linux-smoke.sh native/service/target/debug/forge-service
            "${replay[@]}"
            ;;
        bazel-cluster)
            "${replay[@]}" --cluster
            "${replay[@]}" --rolling-restart
            "${replay[@]}" --weighted-growth
            bash test/disposable-cache/test-rolling-pressure.sh
            local scratch
            scratch=$(mktemp -d "$RUNNER_TEMP/rolling-pressure.XXXXXXXX")
            timeout -k 75s 300s bash test/disposable-cache/rolling.sh --with-pressure \
                "$PWD/native/service/target/debug/forge-service" "$RUNNER_TEMP/bazel" "$scratch" |
                tee "$scratch.log"
            grep -q '^FORGE_DISPOSABLE_ROLLING_PRESSURE_V1_PASS ' "$scratch.log"
            cut -f1,4 "$scratch"/forge-disposable-rolling.*/pressure-builds.tsv
            cat "$scratch"/forge-disposable-rolling.*/{metadata,payload}-wave/overlap
            cat "$scratch"/forge-disposable-rolling.*/pressure-usage.tsv
            bash test/disposable-cache/test-pod-cycle-file-limit.sh
            local pod_scratch
            local -a pod_runs
            pod_scratch=$(mktemp -d "$RUNNER_TEMP/pod-cycle-bazel.XXXXXXXX")
            timeout -k 75s 300s bash test/disposable-cache/rolling.sh --with-pod-cycle \
                "$PWD/native/service/target/debug/forge-service" "$RUNNER_TEMP/bazel" "$pod_scratch" 19140 |
                tee "$pod_scratch.log"
            pod_runs=("$pod_scratch"/forge-disposable-rolling.*)
            [[ ${#pod_runs[@]} == 1 && -d ${pod_runs[0]} ]]
            [[ $(grep -c '^FORGE_DISPOSABLE_POD_CYCLE_BAZEL_PASS ' "$pod_scratch.log") == 1 ]]
            grep -Fxq "FORGE_DISPOSABLE_POD_CYCLE_BAZEL_PASS ${pod_runs[0]}" "$pod_scratch.log"
            ;;
        bazel-recovery)
            "${replay[@]}" --live-growth
            "${replay[@]}" --rebuild
            native/service/target/debug/examples/bazel-evidence workspace \
              native/service/target/debug/forge-service "$RUNNER_TEMP/bazel" \
              "$(rustc --print sysroot)/bin/rustc" test/team-workspace/run.sh
            ;;
    esac
}

source test/ci/examples.sh

guest_tools() {
    cd native/service
    check_example_harnesses Cargo.toml
    test_examples --features guest-lab --test guest_cli -- "${guest_lab_examples[@]}"
    # libtest returns success even if the filter stops matching.
    cargo test --locked --offline --example guest-load -- verify_owner_is_unavailable_without_guest_lab |
        awk '{print} $0 == "test tests::verify_owner_is_unavailable_without_guest_lab ... ok" {seen++}
             END {exit seen != 1}'
    cargo build --locked --offline --example guest-k3s
    PATH="$PWD/target/debug/examples:$PATH" sh ../../test/k3s/traffic/test-ledger.sh
    sh ../../test/k3s/traffic/test-status.sh
    sh ../../test/k3s/traffic/test-direct.sh
    cargo test --locked --offline --features guest-lab --test quorum_cli_lab \
      --example quorum-growth-probe
    test_examples -- "${guest_quorum_examples[@]}"
    sh ../../test/guest/quorum/test-restart.sh
    sh ../../test/guest/quorum/test-voter.sh
    sh ../../test/replicated/test-preflight.sh
    for fixture in ../../test/guest/quorum-growth/*.sh ../../test/guest/quorum-growth/vm/*.sh; do
      sh -n "$fixture"
    done
    sh ../../test/guest/quorum-growth/test-outage-evidence.sh
    sh ../../test/guest/quorum-growth/vm/outage-test.sh
    local dual=../../test/guest/quorum-growth/vm/dual
    for fixture in "$dual"/{build,stage,verify}.sh "$dual"/{guest,large,tests}/*.sh; do
      case "$(head -n 1 "$fixture")" in
        '#!/bin/bash') bash -n "$fixture" ;;
        '#!/bin/sh') sh -n "$fixture" ;;
        *) printf 'Unexpected interpreter in %s\n' "$fixture" >&2; return 1 ;;
      esac
    done
    sh "$dual/tests/repair-relay.sh"
    sh "$dual/tests/bazel-repair-shell.sh"
    bash "$dual/tests/bazel-stage.sh"
    sh ../../test/guest/disposable/tests/portable.sh
    test_examples -- "$growth_example"
    sh ../../test/guest/growth-trials/test-run-pairs.sh
    cargo build --locked --offline --example disk-deltas --example guest-usage --example guest-cost --example guest-summary --example guest-cost-replay
    timeout -k 5 30 target/debug/examples/guest-cost-replay target/debug/examples/disk-deltas target/debug/examples/guest-usage target/debug/examples/guest-cost target/debug/examples/guest-summary
    cargo run --locked --offline --example guest-k3s-audit
}

examples() {
    bash test/ci/examples-test.sh
    cd native/service
    run_default_examples
    cargo run --locked --offline --example dependency-check -- Cargo.toml
}

service_contracts() {
    cd native/service
    cargo build --locked --offline
    bash ../../test/guest/disposable-owner/build-boundary-test.sh "$PWD/target/debug/forge-service"
    bash ../../test/guest/disposable-owner/build-io-test.sh
    cargo build --locked --offline --example bazel-evidence --example forge-verify
    target/debug/examples/forge-verify context --check-only
    target/debug/examples/forge-verify context
    target/debug/examples/forge-verify native-config target/debug/forge-service
    target/debug/examples/forge-verify native-maintenance-fences target/debug/forge-service
    target/debug/examples/forge-verify native-shutdown target/debug/forge-service
    target/debug/examples/forge-verify native-health target/debug/forge-service
    target/debug/examples/forge-verify native-space target/debug/forge-service
    target/debug/examples/forge-verify native-cli target/debug/forge-service
    cargo build --locked --offline --example retention_bench --example retention-model \
      --example writer_wait --example writer-wait-replay
    target/debug/examples/retention-model target/debug/examples/retention_bench
    timeout 120 target/debug/examples/writer_wait 1 continuous > "$RUNNER_TEMP/writer.jsonl"
    target/debug/examples/writer-wait-replay < "$RUNNER_TEMP/writer.jsonl"
}

[[ $# == 1 ]] || { echo 'One verification suite is required' >&2; exit 2; }
case $1 in
    native) native; exit ;;
    tests-[1-9]|tests-10|voter-reclaim|voter-sweep|voter-owner-loss|guest-unit|guest-tools|examples|service-contracts|bazel-smoke|bazel-cluster|bazel-recovery) ;;
    *) echo "Unknown verification suite: $1" >&2; exit 2 ;;
esac
cargo fetch --locked --manifest-path native/service/Cargo.toml
case $1 in
    guest-tools|examples) cargo fetch --locked --manifest-path test/ci/example-guard/Cargo.toml ;;
esac
case $1 in
    tests-[1-9]|tests-10)
        bash test/ci/service.sh "${1#tests-}"
        # Reuse this shard's disposable_edges build. Run the isolated cases
        # separately after the default tests and require exact libtest success.
        if [[ $1 == tests-3 ]]; then
            maximum=large_rolling::cycle::mixed_turnover_max
            cargo test --locked --offline --manifest-path native/service/Cargo.toml \
                --test disposable_edges -- --ignored --exact "$maximum" --test-threads=1 |
                awk -v name="$maximum" '{print} $0 == "test " name " ... ok" {seen++}
                    END {exit seen != 1}'
            converge=expandcli::rolling_expand_cli_converges_eight_to_nineteen_with_retry
            timeout --kill-after=15s 330s cargo test --locked --offline \
                --manifest-path native/service/Cargo.toml --test disposable_edges -- \
                --ignored --exact "$converge" --test-threads=1 |
                awk -v name="$converge" '{print} $0 == "test " name " ... ok" {seen++}
                    END {exit seen != 1}'
            cycle=expandcli::cycle_witness::typed_cycle_route_witness_checks_live_media_and_restore
            timeout --kill-after=15s 180s cargo test --locked --offline \
                --manifest-path native/service/Cargo.toml --test disposable_edges -- \
                --ignored --exact "$cycle" --test-threads=1 |
                awk -v name="$cycle" '{print} $0 == "test " name " ... ok" {seen++}
                    END {exit seen != 1}'
        fi
        if [[ $1 == tests-4 ]]; then
            bash test/ci/voter-loss-test.sh
            bash test/ci/voter-loss.sh
        fi
        ;;
    voter-reclaim|voter-sweep|voter-owner-loss) bash test/ci/voter-loss.sh "$1" ;;
    guest-unit)
        bash test/guest/test-owner-address.sh
        cd native/service
        cargo test --locked --offline --features guest-lab --bin forge-service
        ;;
    guest-tools) guest_tools ;;
    examples) examples ;;
    service-contracts) service_contracts ;;
    bazel-smoke|bazel-cluster|bazel-recovery) bazel_replay "$1" ;;
    *) echo "Unknown verification suite: $1" >&2; exit 2 ;;
esac
