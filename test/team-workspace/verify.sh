#!/usr/bin/env bash
# Verify receipts from run.sh using the Forge explanations and output bytes.
set -euo pipefail
export LC_ALL=C

[[ $# == 1 && -d $1 ]] || { echo "usage: $0 EVIDENCE_DIRECTORY" >&2; exit 2; }
cd -- "$1"

fail() { echo "workspace verification failed: $*" >&2; exit 1; }
bounded() {
    [[ -f $1 && ! -L $1 && $(wc -c < "$1") -le $((1024 * 1024)) ]] ||
        fail "missing, linked, or oversized receipt $1"
}
outputs=(
    capacity.bin capacity.tests.bin cutover.bin cutover.tests.bin disk.bin disk.tests.bin
    capacity.tests.ok cutover.tests.ok disk.tests.ok
    capacity.report cutover.report disk.report release.report
)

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
    local phase=$1 writes=$2 ratio=$3 line name hash actual i=0
    bounded "$phase.hashes"
    while IFS= read -r line; do
        [[ $i -lt ${#outputs[@]} ]] || fail "$phase: extra artifact hash"
        name=${outputs[i]}
        hash=${line%% *}
        [[ $hash =~ ^[a-f0-9]{64}$ && $line == "$hash  ./$name" ]] ||
            fail "$phase: invalid or misplaced hash for $name"
        if [[ $name != *.bin ]]; then
            bounded "$phase-$name"
            actual=$(sha256sum -- "$phase-$name")
            [[ ${actual%% *} == "$hash" ]] || fail "$phase: invalid bytes for $name"
        fi
        i=$((i + 1))
    done < "$phase.hashes"
    [[ $i -eq ${#outputs[@]} ]] || fail "$phase: wrong artifact count"
    for name in capacity cutover disk; do
        printf 'pass\n' | cmp -s - "$phase-$name.tests.ok" ||
            fail "$phase: missing test result for $name"
    done
    expected_capacity | cmp -s - "$phase-capacity.report" || fail "$phase: capacity report"
    cmp -s - "$phase-cutover.report" <<'CUTOVER' || fail "$phase: cutover report"
naive counterexample: acknowledged CAS is absent from replacement D after epoch 2
safe model: 168 states; 12 acknowledged states; crash recovery, dual-write, reconciliation, and epoch fence invariants hold
CUTOVER
    printf '{"read_bytes":1536,"write_bytes":%s,"flushes":2,"logical_bytes":2048,"write_amplification":%s}\n' "$writes" "$ratio" |
        cmp -s - "$phase-disk.report" || fail "$phase: disk report"
    cat -- "$phase-capacity.report" "$phase-cutover.report" "$phase-disk.report" |
        cmp -s - "$phase-release.report" || fail "$phase: combined report"
}

check_explanation() {
    local before=$1 after=$2 before_hits=$3 after_hits=$4 changed=$5
    local log="explain-$1-$2.txt" label hits
    bounded "$log"
    for label in Before After; do
        hits=$after_hits
        if [[ $label == Before ]]; then hits=$before_hits; fi
        grep -Fxq "$label outcomes | remote hits: $hits | disk hits: 0 | local executions: $((13 - hits)) | remote executions: 0 | unknown outcomes: 0" "$log" ||
            fail "$log: unexpected $label outcomes"
    done
    grep -Fxq 'Records before/after: 13/13 | unkeyed: 0/0 | explicitly noncacheable: 0/0' "$log" ||
        fail "$log: unexpected record coverage"
    grep -Fxq "Keys matched: 13 | changed: $changed | incomplete evidence: 0 | ambiguous: 0 | before only: 0 | after only: 0" "$log" ||
        fail "$log: unexpected action changes"
    if [[ $after == edit ]]; then
        grep -Eq '^"//:disk".*/disk\.report": changed.*changed "fixtures/after\.stat"' "$log" ||
            fail "$log: missing source edit"
        grep -Eq '^"//:reports".*/release\.report": changed.*changed "[^"]*/disk\.report"' "$log" ||
            fail "$log: missing derived input change"
    fi
    printf '%s %s: %s remote hits, %s local executions\n' "$before" "$after" "$after_hits" "$((13 - after_hits))"
}

for phase in cold warm edit repeat; do
    bounded "$phase.log"
    [[ -s $phase.log ]] || fail "$phase: empty build transcript"
    if grep -Eiq 'warning:.*(cache|rpc|upload|remote)|fallback.*local|local.*fallback|falling back to local|error:|fatal:' "$phase.log"; then
        fail "$phase: build error or cache warning; inspect $PWD/$phase.log"
    fi
done

check_outputs cold 5120 2.5
check_outputs warm 5120 2.5
check_outputs edit 7168 3.5
check_outputs repeat 7168 3.5
cmp -s cold.hashes warm.hashes || fail "warm artifacts differ from cold"
cmp -s edit.hashes repeat.hashes || fail "repeat artifacts differ from edit"
changed_outputs=$(awk 'NR == FNR { hash[$2] = $1; next } hash[$2] != $1 { print $2 }' warm.hashes edit.hashes)
[[ $changed_outputs == $'./disk.report\n./release.report' ]] || fail "edit artifact change set differs"

check_explanation cold warm 0 13 0
check_explanation warm edit 13 11 2
check_explanation edit repeat 11 13 0
