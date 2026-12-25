# A simultaneous repair can briefly hold the status reader's lock.
# Retry only its exact busy reply. A valid count is never resampled.
debt() (
    label=$1
    sample=0
    while :; do
        sample=$((sample + 1))
        errors="$out/$label.debt.$sample.stderr"
        status=0
        router_exec 8 forge-service repair-status /data >"$out/$label.debt.json" 2>"$errors" || status=$?
        if [ "$status" = 0 ]; then break; fi
        if [ "$status" != 1 ] || [ -s "$out/$label.debt.json" ] || [ "$sample" -ge 5 ] ||
            ! awk 'NR == 1 && $0 == "Error: \"repair status busy\"" {next}
                   NR == 2 && $0 == "command terminated with exit code 1" {next}
                   {invalid=1} END {exit (invalid || !NR)}' "$errors"; then
            cat "$errors" >&2
            exit 1
        fi
        sleep .25
    done
    # The versioned verifier checks both the top-level and group totals.
    entries=$(awk -F '"entries"[[:space:]]*:[[:space:]]*' 'NF > 1 {
        value=$2; sub(/[^0-9].*$/, "", value)
        if (value ~ /^(0|[1-9][0-9]*)$/ && length(value) <= 3) print value
        exit
    }' "$out/$label.debt.json")
    [ -n "$entries" ] && validate debt 1 "$entries" <"$out/$label.debt.json" || exit 1
    printf '%s\n' "$entries"
)

expect_debt() {
    observed=$(debt "$1") || fail "No valid repair count at $1"
    [ "$observed" = "$2" ] || fail "Expected $2 repairs at $1, received $observed"
}
