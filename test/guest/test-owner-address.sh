#!/usr/bin/env bash
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
rustc --edition 2024 -D warnings "$here/owner-address.rs" -o "$scratch/ordinary"
"$scratch/ordinary"
rustc --edition 2024 -D warnings --cfg 'feature="guest-lab"' "$here/owner-address.rs" -o "$scratch/guest"
"$scratch/guest"
