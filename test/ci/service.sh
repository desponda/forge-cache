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
service=$(pwd -P)

# Use Cargo's live inventory, including implicit targets. The planner is
# deliberately independent of the service build and its feature graph.
cargo metadata --offline --locked --no-deps --format-version 1 |
    jq -er --arg manifest "$service/Cargo.toml" -f "$here/service-targets.jq"         >"$scratch/targets.tsv"
rustc --edition 2024 "$here/service-plan.rs" -o "$scratch/plan"
"$scratch/plan" "$scratch/targets.tsv" "$here/service-times.tsv" "$1"
