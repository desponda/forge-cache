#!/usr/bin/env bash
# Offline negative controls for the migration runner's evidence boundary.
set -euo pipefail
export LC_ALL=C
unset CDPATH
fixture=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$fixture/migration-checks.sh"

scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
scratch=$(realpath -- "$scratch")
fail() { printf '%s\n' "$*" >&2; exit 1; }

reject() {
    local diagnostic=$1
    shift
    if ( "$@" ) >"$scratch/rejection.log" 2>&1; then
        fail "accepted bad evidence: $diagnostic"
    fi
    grep -Fq -- "$diagnostic" "$scratch/rejection.log" || fail "unexpected rejection: $diagnostic"
}

report=$scratch/canary.report
detail() {
    printf '"//:%s" "%s" outputs "%s": no differences in comparable action fields | [runner=linux-sandbox, cacheable=yes, logged cacheHit=false] → [runner=remote cache hit, cacheable=yes, logged cacheHit=true]\n' "$@"
}

prefix=bazel-out/k8-fastbuild/bin
write_report() {
    printf '%s\n' \
        'After outcomes | remote hits: 4 | disk hits: 0 | local executions: 9 | remote executions: 0 | unknown outcomes: 0' \
        'Records before/after: 13/13 | unkeyed: 0/0 | explicitly noncacheable: 0/0' \
        "Keys matched: $1 | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: 0 | after only: 0" \
        'Action identities matched: 13'
    detail capacity OnboardCompile "$prefix/capacity.bin"
    detail capacity OnboardCompileTests "$prefix/capacity.tests.bin"
    detail capacity OnboardTest "$prefix/capacity.tests.ok"
    detail "$2" "$3" "$4"
    printf 'Detail rows omitted: %s\n' "$5"
}

write_report 13 capacity OnboardReport "$prefix/capacity.report" 0 >"$report"
check_build_report "$report" 4 9
check_canary_hit_roster "$report"

bad_report=$scratch/bad-identity.report
sed '/^Action identities matched:/d' "$report" >"$bad_report"
reject 'expected exactly one Action identities matched: 13' check_build_report "$bad_report" 4 9
{ cat "$report"; printf '%s\n' 'Action identities matched: 13'; } >"$bad_report"
reject 'expected exactly one Action identities matched: 13' check_build_report "$bad_report" 4 9
sed 's/^Action identities matched: 13$/Action identities matched: 4/' "$report" >"$bad_report"
reject 'expected exactly one Action identities matched: 13' check_build_report "$bad_report" 4 9
sed 's/^Action identities matched: 13$/Action identities matched: 013/' "$report" >"$bad_report"
reject 'expected exactly one Action identities matched: 13' check_build_report "$bad_report" 4 9

printf '%s\n' \
    'After outcomes | remote hits: 0 | disk hits: 0 | local executions: 4 | remote executions: 0 | unknown outcomes: 0' \
    'Records before/after: 13/4 | unkeyed: 0/0 | explicitly noncacheable: 0/0' \
    'Keys matched: 4 | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: 9 | after only: 0' \
    'Action identities matched: 4' >"$scratch/seed.report"
check_build_report "$scratch/seed.report" 0 4

write_report 12 capacity OnboardReport "$prefix/capacity.report" 0 >"$report"
reject 'action inputs differ' check_build_report "$report" 4 9

write_report 13 cutover OnboardReport "$prefix/capacity.report" 0 >"$report"
reject 'four seeded actions' check_canary_hit_roster "$report"
write_report 13 capacity OnboardReport 'unrelated/capacity.report' 0 >"$report"
reject 'four seeded actions' check_canary_hit_roster "$report"
write_report 13 capacity OnboardTest "$prefix/capacity.report" 0 >"$report"
reject 'four seeded actions' check_canary_hit_roster "$report"
write_report 13 capacity OnboardTest "$prefix/capacity.tests.ok" 0 >"$report"
reject 'four seeded actions' check_canary_hit_roster "$report"
write_report 13 capacity OnboardReport "$prefix/capacity.report" 1 >"$report"
reject 'details truncated' check_canary_hit_roster "$report"

work="$scratch/workspace with spaces"
evidence="$work/evidence"
bin="$work/base-canary/execroot/onboard/$prefix"
warm="$work/base-warm/execroot/onboard/$prefix"
mkdir -p -- "$work/workspace" "$evidence" "$bin" "$warm"
printf 'capacity\n' >"$warm/capacity.bin"
printf 'a different artifact\n' >"$warm/capacity.report"
(cd -- "$warm" && sha256sum -- ./capacity.bin ./capacity.report) >"$evidence/warm.hashes"
ln -s -- "$warm" "$work/workspace/bazel-bin"
reject 'stale output base' outputs canary capacity.bin
rm -- "$work/workspace/bazel-bin"
ln -s -- "$bin" "$work/workspace/bazel-bin"
reject 'missing, linked, unreadable, or oversized capacity.bin' outputs canary capacity.bin
cp -- "$warm/capacity.report" "$bin/capacity.bin"
reject 'wrong bytes for capacity.bin' outputs canary capacity.bin
rm -- "$bin/capacity.bin"
ln -s -- "$warm/capacity.bin" "$bin/capacity.bin"
reject 'missing, linked, unreadable, or oversized capacity.bin' outputs canary capacity.bin
rm -- "$bin/capacity.bin"
cp -- "$warm/capacity.bin" "$bin/capacity.bin"
outputs canary capacity.bin >"$scratch/hash"
head -n 1 "$evidence/warm.hashes" | cmp -s - "$scratch/hash"

# A build definition can change without changing any comparable action.
# Keep the staged inputs tied to a receipt taken before the reference build.
inputs="$scratch/input workspace"
mkdir -p -- "$inputs/fixtures" "$inputs/disk-deltas"
for path in WORKSPACE BUILD.bazel onboard.bzl capacity.rs cutover_oracle.rs disk-deltas.rs \
    disk-deltas/builds.rs disk-deltas/saved.rs run-id toolchain.receipt fixtures/before.stat fixtures/after.stat; do
    printf '%s\n' "$path" >"$inputs/$path"
done
manifest="$scratch/inputs.sha256"
workspace_inputs "$inputs" >"$manifest"
check_workspace_inputs "$inputs" "$manifest"
for module in builds saved; do
    printf 'edited\n' > "$inputs/disk-deltas/$module.rs"
    reject 'staged workspace inputs differ' check_workspace_inputs "$inputs" "$manifest"
    printf '%s\n' "disk-deltas/$module.rs" > "$inputs/disk-deltas/$module.rs"
done
check_workspace_inputs "$inputs" "$manifest"
sed '$d' "$manifest" >"$scratch/incomplete.sha256"
reject 'staged workspace inputs differ' check_workspace_inputs "$inputs" "$scratch/incomplete.sha256"
cp -- "$inputs/BUILD.bazel" "$scratch/BUILD.bazel"
printf '# comment added after the build\n' >>"$inputs/BUILD.bazel"
reject 'staged workspace inputs differ' check_workspace_inputs "$inputs" "$manifest"
cp -- "$scratch/BUILD.bazel" "$inputs/BUILD.bazel"
mv -- "$inputs/fixtures" "$scratch/fixtures"
ln -s -- "$scratch/fixtures" "$inputs/fixtures"
reject 'missing or linked fixture directory' check_workspace_inputs "$inputs" "$manifest"
rm -- "$inputs/fixtures"
mv -- "$scratch/fixtures" "$inputs/fixtures"
rm -- "$inputs/onboard.bzl"
printf 'onboard.bzl\n' >"$scratch/onboard.bzl"
ln -s -- "$scratch/onboard.bzl" "$inputs/onboard.bzl"
reject 'missing, linked, unreadable, or oversized onboard.bzl' check_workspace_inputs "$inputs" "$manifest"

# Use a tiny cap to exercise the exact limit and the one-byte overflow.
printf '1234' >"$scratch/log"
bounded "$scratch/log" 4
printf '5' >>"$scratch/log"
reject 'oversized log' bounded "$scratch/log" 4

run_stage capture_build sh -c 'exit 7'
[[ $stage_exit == 7 && -z $stage_pid ]] || fail 'workload failure status was lost'
run_stage capture_build sh -c 'exit 0'
[[ $stage_exit == 0 && -z $stage_pid ]] || fail 'successful workload did not reap cleanly'
run_stage capture_build head -c 2097152 /dev/zero >"$scratch/capture"
[[ $(wc -c <"$scratch/capture") -eq 1048577 ]] || fail 'capture exceeds the overflow witness'
reject 'oversized capture' bounded "$scratch/capture" 1048576
printf '%s\n' 'PASS: migration evidence negative controls'
