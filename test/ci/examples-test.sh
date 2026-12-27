#!/usr/bin/env bash
# A real Cargo package with no third-party dependencies or service launches.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export CARGO_NET_OFFLINE=true CARGO_TARGET_DIR="$tmp/target"
source "$here/examples.sh"
cd "$tmp"
mkdir -p src examples
cat >Cargo.toml <<'TOML'
[package]
name = "forge-service"
version = "0.0.0"
edition = "2024"
[features]
guest-lab = []
[[example]]
name = "automatic"
test = true
TOML
echo 'fn main() {}' >src/main.rs
for name in automatic "${guest_lab_examples[@]}" "${guest_quorum_examples[@]}" "$growth_example"; do
    echo 'fn main() {} #[test] fn already_covered() { panic!("duplicate dispatch"); }' >"examples/$name.rs"
done
echo 'fn main() {} #[test] fn ordinary_test() { assert!(!cfg!(feature="guest-lab")); }' >examples/ordinary.rs
mkdir tests
echo '#[test] fn guest_cli() { assert!(cfg!(feature="guest-lab")); }' >tests/guest_cli.rs
echo 'fn main() {} #[test] fn guest_only() { assert!(cfg!(feature="guest-lab")); }' >examples/guest-load.rs
cargo generate-lockfile --offline
[[ $(service_inventory | automatic_examples) == true ]]
sed "s/test = true/test = false/" Cargo.toml >build-only.toml
mv Cargo.toml automatic.toml
mv build-only.toml Cargo.toml
[[ $(service_inventory | automatic_examples) == false ]]
mv automatic.toml Cargo.toml
test_examples --features guest-lab --test guest_cli -- guest-load >guest.log 2>&1 ||
    { cat guest.log >&2; exit 1; }
grep -Fxq 'test guest_cli ... ok' guest.log
grep -Fxq 'test guest_only ... ok' guest.log

# Preserve the ordinary test-profile build and leave automatic and guest
# harnesses to their existing suites.
cargo build --locked --offline --profile test --example ordinary
test -x "$CARGO_TARGET_DIR/debug/examples/ordinary"
run_default_examples >positive.log 2>&1 || { cat positive.log >&2; exit 1; }
grep -Fxq 'test ordinary_test ... ok' positive.log

# Stable Cargo metadata does not distinguish harness=false. If the guard
# fails, Cargo runs this application successfully and skips the panic.
cat >>Cargo.toml <<'TOML'
[[ "example" ]]
name = "manual"
TOML
cat >examples/manual.rs <<'RS'
fn main() { std::fs::write("main-ran", b"").unwrap(); }
#[test] fn must_run() { panic!("must not be skipped"); }
RS
cp Cargo.toml ordinary.toml
printf '%s\n' '"har\u006eess" = false' >>Cargo.toml
if run_default_examples >manual.log 2>&1 || [[ -e main-ran ]]; then
    cat manual.log >&2
    echo 'accepted a custom example harness' >&2
    exit 1
fi
grep -Fq 'custom example harness: manual' manual.log
cp ordinary.toml Cargo.toml
if run_default_examples >explicit.log 2>&1 || [[ -e main-ran ]]; then exit 1; fi
grep -Fxq 'test must_run ... FAILED' explicit.log
echo 'fn main() {}' >examples/manual.rs

mkdir examples/new-target
echo 'fn main() {} #[test] fn newly_discovered() { panic!("new failure"); }' >examples/new-target/main.rs
if run_default_examples >failed.log 2>&1; then
    echo 'missed new failing example' >&2
    exit 1
fi
grep -Fxq 'test newly_discovered ... FAILED' failed.log

reject() {
    local reason=$1
    if example_plan >plan 2>err; then
        echo "accepted $reason" >&2
        exit 1
    fi
    grep -Fq "$reason" err || { cat err >&2; exit 1; }
}
# Removing every default target must never invoke unfiltered Cargo.
(guest_lab_examples+=(ordinary manual new-target); reject 'empty default')
(guest_lab_examples+=(ordinary ordinary); reject 'duplicate')
(mv examples/guest-load.rs guest-load.rs; reject 'guest-load'; mv guest-load.rs examples/)
(guest_lab_examples+=(automatic); reject 'automatic')
cat >>Cargo.toml <<'TOML'
[[example]]
name = "ordinary"
required-features = ["guest-lab"]
TOML
reject 'feature-gated'
echo 'example coverage fixture passed'
