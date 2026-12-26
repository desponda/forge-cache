#!/usr/bin/env bash
# Verify receipts from run.sh against retained output bases and Forge explanations.
set -euo pipefail
export LC_ALL=C
umask 077
shopt -s nullglob

[[ $# == 2 && $1 == /* && -d $1 && ! -L $1 && $2 == /* && -f $2 && -x $2 && ! -L $2 ]] || {
    echo "usage: $0 EVIDENCE_DIRECTORY ABSOLUTE_FORGE_SERVICE" >&2
    exit 2
}
fail() { echo "workspace verification failed: $*" >&2; exit 1; }

evidence=$(realpath "$1") || fail "cannot resolve evidence directory"
[[ ${evidence##*/} == evidence ]] || fail "expected the runner's evidence directory"
run_dir=${evidence%/evidence}
[[ -d $run_dir && ! -L $run_dir ]] || fail "missing or linked run directory"
run_dir=$(realpath "$run_dir") || fail "cannot resolve run directory"
[[ $evidence == "$run_dir/evidence" ]] || fail "evidence escaped its run directory"
forge=$(realpath "$2") || fail "cannot resolve Forge executable"
[[ $forge == "$2" ]] || fail "Forge executable path must be canonical"

bounded() {
    [[ -f $1 && ! -L $1 && $(wc -c < "$1") -le $((1024 * 1024)) ]] ||
        fail "missing, linked, or oversized receipt ${1##*/}"
}
artifact() {
    [[ -f $1 && ! -L $1 ]] || fail "missing or linked output ${1##*/}"
    local bytes
    bytes=$(wc -c < "$1") || fail "cannot stat output ${1##*/}"
    bytes=${bytes//[[:space:]]/}
    [[ $bytes =~ ^[0-9]+$ && $bytes -le $((8 * 1024 * 1024)) ]] ||
        fail "oversized or invalid output ${1##*/}"
}

outputs=(
    capacity.bin capacity.tests.bin cutover.bin cutover.tests.bin disk.bin disk.tests.bin
    capacity.tests.ok cutover.tests.ok disk.tests.ok
    capacity.report cutover.report disk.report release.report
)
phases=(cold warm edit repeat)

phase_bin_dir() {
    local phase=$1 base="$run_dir/base-$1" base_real workspace bin
    local workspaces bins
    base="$run_dir/base-$phase"
    [[ -d $base && ! -L $base ]] || fail "$phase: missing or linked output base"
    base_real=$(realpath "$base") || fail "$phase: cannot resolve output base"
    [[ $base_real == "$base" ]] || fail "$phase: output base path is not canonical"
    workspaces=("$base_real"/execroot/*)
    [[ ${#workspaces[@]} == 1 && -d ${workspaces[0]} && ! -L ${workspaces[0]} ]] ||
        fail "$phase: expected one workspace under output base"
    workspace=${workspaces[0]}
    bins=("$workspace"/bazel-out/*-fastbuild/bin)
    [[ ${#bins[@]} == 1 && -d ${bins[0]} ]] ||
        fail "$phase: expected one fastbuild configuration bin directory"
    bin=$(realpath "${bins[0]}") || fail "$phase: cannot resolve configuration bin directory"
    [[ -d $bin && $bin == "$base_real/"* ]] || fail "$phase: configuration bin directory escapes output base"
    printf '%s\n' "$bin"
}

# Each phase must retain exactly one original output base and one config bin.
for phase in "${phases[@]}"; do
    phase_bin_dir "$phase" >/dev/null
done

expected_capacity() {
    echo 'Model only | unique PB, copies, TB/node, target fill % 1 3 32 75'
    echo 'mean KiB | unique chunks | index bytes per copy | replicated bytes | min nodes'
    local kib chunk count index copies
    for kib in 16 64 128 256; do
        chunk=$((kib * 1024))
        count=$(((10**15 + chunk - 1) / chunk))
        index=$((count * 64))
        copies=$((3 * (10**15 + index)))
        printf '%s | %s | %s | %s | %s\n' "$kib" "$count" "$index" "$copies" \
            "$(((copies + 24 * 10**12 - 1) / (24 * 10**12)))"
    done
}

check_outputs() {
    local phase=$1 line name hash actual source copied i=0 bin
    bin=$(phase_bin_dir "$phase")
    bounded "$evidence/$phase.hashes"
    while IFS= read -r line; do
        [[ $i -lt ${#outputs[@]} ]] || fail "$phase: extra artifact hash"
        name=${outputs[i]}
        hash=${line%% *}
        [[ $hash =~ ^[a-f0-9]{64}$ && $line == "$hash  ./$name" ]] ||
            fail "$phase: invalid or misplaced hash for $name"

        source="$bin/$name"
        artifact "$source"
        actual=$(sha256sum -- "$source") || fail "$phase: cannot hash $name"
        [[ ${actual%% *} == "$hash" ]] || fail "$phase: output-base bytes differ for $name"
        if [[ $name == *.bin ]]; then
            [[ $(od -An -tx1 -N4 -- "$source" | tr -d '[:space:]') == 7f454c46 ]] ||
                fail "$phase: expected ELF output $name"
        else
            copied="$evidence/$phase-$name"
            bounded "$copied"
            actual=$(sha256sum -- "$copied") || fail "$phase: cannot hash receipt $name"
            [[ ${actual%% *} == "$hash" ]] || fail "$phase: invalid receipt bytes for $name"
            cmp -s "$source" "$copied" || fail "$phase: receipt differs from output-base $name"
        fi
        i=$((i + 1))
    done < "$evidence/$phase.hashes"
    [[ $i -eq ${#outputs[@]} ]] || fail "$phase: wrong artifact count"
    for name in capacity cutover disk; do
        cmp -s <(printf 'pass\n') "$evidence/$phase-$name.tests.ok" ||
            fail "$phase: missing test result for $name"
    done
    cmp -s <(expected_capacity) "$evidence/$phase-capacity.report" || fail "$phase: capacity report"
    cmp -s "$evidence/$phase-cutover.report" <(cat <<'CUTOVER'
naive counterexample: acknowledged CAS is absent from replacement D after epoch 2
safe model: 168 states; 12 acknowledged states; crash recovery, dual-write, reconciliation, and epoch fence invariants hold
CUTOVER
    ) || fail "$phase: cutover report"
    local writes ratio
    if [[ $phase == cold || $phase == warm ]]; then writes=5120 ratio=2.5; else writes=7168 ratio=3.5; fi
    cmp -s <(printf '{"read_bytes":1536,"write_bytes":%s,"flushes":2,"logical_bytes":2048,"write_amplification":%s}\n' "$writes" "$ratio") \
        "$evidence/$phase-disk.report" || fail "$phase: disk report"
    cmp -s <(cat "$evidence/$phase-capacity.report" "$evidence/$phase-cutover.report" \
        "$evidence/$phase-disk.report") "$evidence/$phase-release.report" || fail "$phase: combined report"
}

check_explanation() {
    local before=$1 after=$2 before_hits=$3 after_hits=$4 changed=$5
    local log="$evidence/explain-$before-$after.txt" label hits
    bounded "$log"
    for label in Before After; do
        hits=$after_hits
        if [[ $label == Before ]]; then hits=$before_hits; fi
        grep -Fxq "$label outcomes | remote hits: $hits | disk hits: 0 | local executions: $((13 - hits)) | remote executions: 0 | unknown outcomes: 0" "$log" ||
            fail "${log##*/}: unexpected $label outcomes"
    done
    grep -Fxq 'Records before/after: 13/13 | unkeyed: 0/0 | explicitly noncacheable: 0/0' "$log" ||
        fail "${log##*/}: unexpected record coverage"
    grep -Fxq "Keys matched: 13 | changed: $changed | incomplete evidence: 0 | ambiguous: 0 | before only: 0 | after only: 0" "$log" ||
        fail "${log##*/}: unexpected action changes"
    if [[ $after == edit ]]; then
        grep -Eq '^"//:disk".*/disk\.report": changed.*changed "fixtures/after\.stat"' "$log" ||
            fail "${log##*/}: missing source edit"
        grep -Eq '^"//:reports".*/release\.report": changed.*changed "[^\"]*/disk\.report"' "$log" ||
            fail "${log##*/}: missing derived input change"
    fi
    printf '%s %s: %s remote hits, %s local executions\n' "$before" "$after" "$after_hits" "$((13 - after_hits))"
}

tmp=$(mktemp -d) || fail "cannot create bounded explanation scratch"
trap 'rm -rf -- "$tmp"' EXIT
timeout_args=(timeout -k 1 10)
if [[ ${FORGE_WORKSPACE_MANAGED:-0} == 1 ]]; then
    timeout_args=(timeout --foreground -k 1 10)
fi

recheck_explanation() {
    local before=$1 after=$2 saved="$evidence/explain-$1-$2.txt" generated="$tmp/$1-$2.txt" bytes
    bounded "$saved"
    env -i PATH=/usr/bin:/bin LC_ALL=C "${timeout_args[@]}" "$forge" explain \
        "$evidence/$before.json" "$evidence/$after.json" |
        head -c "$((1024 * 1024 + 1))" > "$generated" ||
        fail "Forge explain failed, timed out, or exceeded output limit for $before/$after"
    bytes=$(wc -c < "$generated")
    [[ $bytes -le $((1024 * 1024)) ]] || fail "Forge explain output exceeded limit for $before/$after"
    cmp -s "$saved" "$generated" || fail "saved explanation differs for $before/$after"
}

for phase in "${phases[@]}"; do
    bounded "$evidence/$phase.json"
    [[ -s $evidence/$phase.json ]] || fail "$phase: empty raw execution log"
    bounded "$evidence/$phase.log"
    [[ -s $evidence/$phase.log ]] || fail "$phase: empty build transcript"
    if grep -Eiq 'warning:.*(cache|rpc|upload|remote)|fallback.*local|local.*fallback|falling back to local|error:|fatal:' "$evidence/$phase.log"; then
        fail "$phase: build error or cache warning; inspect $evidence/$phase.log"
    fi
    check_outputs "$phase"
done

cmp -s "$evidence/cold.hashes" "$evidence/warm.hashes" || fail "warm artifacts differ from cold"
cmp -s "$evidence/edit.hashes" "$evidence/repeat.hashes" || fail "repeat artifacts differ from edit"
changed_outputs=$(awk 'NR == FNR { hash[$2] = $1; next } hash[$2] != $1 { print $2 }' \
    "$evidence/warm.hashes" "$evidence/edit.hashes")
[[ $changed_outputs == $'./disk.report\n./release.report' ]] || fail "edit artifact change set differs"

recheck_explanation cold warm
recheck_explanation warm edit
recheck_explanation edit repeat
check_explanation cold warm 0 13 0
check_explanation warm edit 13 11 2
check_explanation edit repeat 11 13 0
