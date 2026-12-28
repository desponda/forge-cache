#!/bin/sh
# Required Linux guest-tools checks. The real VM rehearsal stays separate.
set -eu
umask 077
export LC_ALL=C
here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd -P)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
trap 'exit 1' HUP INT TERM

sh "$here/verify.sh"
rustc --test --edition 2024 -D warnings "$here/../bazel/refusal.rs" -o "$scratch/refusal-tests"
"$scratch/refusal-tests" >"$scratch/results" || { cat "$scratch/results"; exit 1; }
cat "$scratch/results"
# An empty fixture binary also exits successfully.
grep -Eq '^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored;' "$scratch/results"
