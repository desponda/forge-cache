#!/usr/bin/env bash
# Compare all ten driver shards against real, unsharded Cargo on a small package.
# Fetch only the locked CI guard before putting the fixture itself offline.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
cargo fetch --locked --manifest-path "$here/example-guard/Cargo.toml"
export CARGO_NET_OFFLINE=true
mkdir -p "$tmp"/{native/service/{src,tests,examples},test/ci}
cp "$here"/{service.sh,service-plan.rs,service-targets.jq,examples.sh} "$tmp/test/ci/"
ln -s "$here/example-guard" "$tmp/test/ci/example-guard"
cd "$tmp/native/service"
cat > Cargo.toml <<'TOML'
[package]
name = "forge-service"
version = "0.0.0"
edition = "2024"
[[example]]
name = "harness"
test = true
TOML
printf 'fn main() {}\n' >build.rs
cat >src/lib.rs <<'RS'
/// ```
/// assert_eq!(2 + 2, 4);
/// ```
pub fn example() {}
#[test]
fn distinct_lib_test() { assert!(std::env::var_os("CI_SERVICE_FIXTURE_FAIL").is_none()); }
RS
printf 'fn main() {}\n#[test] fn distinct_bin_test() {}\n' >src/main.rs
printf 'fn main() {}\n#[test] fn only_explicitly_tested_example() { panic!("build-only example ran"); }\n' >examples/ordinary.rs
printf 'fn main() {}\n#[test] fn distinct_example_test() {}\n' >examples/harness.rs
for n in {1..10}; do
    printf '#[test] fn integration_%s() { assert!(std::path::Path::new(env!("CARGO_BIN_EXE_forge-service")).is_file()); }\n' "$n" >"tests/probe_$n.rs"
done
cat >>tests/probe_1.rs <<'RS'
#[test]
#[ignore]
fn private_child() {}
#[test]
fn calls_private_child() {
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "private_child", "--ignored"])
        .status().unwrap();
    assert!(status.success());
}
RS
cargo generate-lockfile --offline
printf 'lib:forge_service\t5\n' >"$tmp/test/ci/service-times.tsv"

export CARGO_TARGET_DIR="$tmp/default"
cargo test --locked -- --show-output >"$tmp/default.log" 2>&1 || { cat "$tmp/default.log" >&2; exit 1; }
test -x "$CARGO_TARGET_DIR/debug/examples/ordinary"
cd "$tmp"
for shard in {1..10}; do
    export CARGO_TARGET_DIR="$tmp/shard$shard"
    bash test/ci/service.sh "$shard" >"$tmp/out$shard.log" 2>&1 || {
        cat "$tmp/out$shard.log" >&2
        exit 1
    }
done
# Include ignored libtest dispositions. Additional nested libtest output
# appears in both ledgers because the exact test harness flags are preserved.
ledger() {
    LC_ALL=C awk '/^test .+ \.\.\. (ok|ignored(, .*)?)$/ { print }' "$@" | LC_ALL=C sort
}
ledger "$tmp/default.log" >"$tmp/default.cases"
ledger "$tmp"/out*.log >"$tmp/shards.cases"
diff -u "$tmp/default.cases" "$tmp/shards.cases"
test "$(find "$tmp"/shard*/debug/examples -type f -name ordinary -print 2>/dev/null | wc -l | tr -d ' ')" = 1
if bash test/ci/service.sh 01 >"$tmp/bad-shard.log" 2>&1; then
    echo 'noncanonical shard accepted' >&2
    exit 1
fi
for shard in {1..10}; do
    if grep -q '^  lib:forge_service ' "$tmp/out$shard.log"; then
        export CARGO_TARGET_DIR="$tmp/shard$shard"
        if CI_SERVICE_FIXTURE_FAIL=1 bash test/ci/service.sh "$shard" >"$tmp/failure.log" 2>&1; then
            echo 'failed Cargo test accepted' >&2
            exit 1
        fi
        grep -q '^test distinct_lib_test \.\.\. FAILED$' "$tmp/failure.log"
        break
    fi
done
test -s "$tmp/failure.log"
cp "$tmp/test/ci/service-times.tsv" "$tmp/valid.tsv"
printf 'test:missing\t5\n' >>"$tmp/test/ci/service-times.tsv"
if bash test/ci/service.sh 1 >"$tmp/bad-timing.log" 2>&1; then
    echo 'stale timing accepted' >&2
    exit 1
fi
grep -q 'unknown, invalid or repeated timing test:missing' "$tmp/bad-timing.log"
mv "$tmp/valid.tsv" "$tmp/test/ci/service-times.tsv"

# Repeat the shard that actually ran the automatic example. A custom
# harness would silently execute main and skip a failing Rust test.
printf 'harness = false\n' >>native/service/Cargo.toml
cat >native/service/examples/harness.rs <<'RS'
fn main() { std::fs::write("MAIN_RAN", b"").unwrap(); }
#[test] fn missed_test() { panic!("must run"); }
RS
for shard in {1..10}; do
    if grep -q '^  example:harness ' "$tmp/out$shard.log"; then
        export CARGO_TARGET_DIR="$tmp/shard$shard"
        if bash test/ci/service.sh "$shard" >"$tmp/custom.log" 2>&1 || [[ -e native/service/MAIN_RAN ]]; then
            cat "$tmp/custom.log" >&2
            echo 'automatic example bypassed the test harness' >&2
            exit 1
        fi
        break
    fi
done
grep -Fq 'custom example harness: harness' "$tmp/custom.log"
echo 'service shard fixture passed'
