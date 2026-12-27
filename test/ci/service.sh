#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 || ! $1 =~ ^([1-9]|10)$ ]]; then
    echo 'usage: bash test/ci/service.sh SHARD (1..10)' >&2
    exit 2
fi
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
cd "$here/../../native/service"
source "$here/examples.sh"

# Use the same validated inventory for dispatch and for deciding whether
# this package can run automatic example tests. Build-only examples never
# execute here and need no guard dependency on these runners.
service_inventory >"$scratch/targets.tsv"
automatic=$(automatic_examples <"$scratch/targets.tsv")
if [[ $automatic != false ]]; then
    cargo fetch --locked --manifest-path "$here/example-guard/Cargo.toml"
    check_example_harnesses Cargo.toml
fi
rustc --edition 2024 "$here/service-plan.rs" -o "$scratch/plan"
"$scratch/plan" "$scratch/targets.tsv" "$here/service-times.tsv" "$1"
