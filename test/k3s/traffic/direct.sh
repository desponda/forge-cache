#!/bin/sh
# Sourced by run.sh after repair converges and verify_ledger writes ranges.
# Run guest-load on the control guest using its isolated owner links.

direct_recovery() (
    [ "$#" = 0 ] || fail 'Direct recovery takes no arguments'
    ranges=$out/ranges
    [ -f "$ranges" ] && [ ! -L "$ranges" ] || fail 'Missing direct recovery ranges'
    totals=$(awk '
        NR > 128 || length($0) > 8 || $0 !~ /^1[0-9][0-9][0-9] [1-9][0-9]*$/ {
            invalid = 1
            exit 1
        }
        {
            if ($1 < 1024 || $1 + $2 > 1152 || (NR > 1 && $1 <= end)) {
                invalid = 1
                exit 1
            }
            end = $1 + $2
            acknowledged += $2
        }
        END {
            if (invalid || NR == 0) exit 1
            print NR, acknowledged
        }' "$ranges") || fail 'Invalid direct recovery ranges'
    set -- $totals
    range_count=$1 acknowledged=$2

    direct_verify() {
        result="$out/direct.$pod.$1.$2"
        (
            ulimit -f 1024 || exit 1
            timeout -k 2 10 guest-load verify-owner "$port" "$1" "$2"
        ) >"$result.load.json" 2>"$result.load.stderr" ||
            fail "Direct verification failed on $pod for range $1 $2"
        validate load verify "$port" "$1" "$2" <"$result.load.json" >/dev/null \
            2>"$result.validator.stderr" ||
            fail "Invalid direct receipt from $pod for range $1 $2"
    }

    for port in 19101 19102 19103; do
        pod=forge-owner$((port - 19100))-0
        before=$(identity "$pod" direct-before) || fail "Cannot identify $pod before direct verification"
        direct_verify 0 32 || exit 1
        while IFS=' ' read -r start count || [ -n "$start" ]; do
            direct_verify "$start" "$count" || exit 1
        done <"$ranges"
        after=$(identity "$pod" direct-after) || fail "Cannot identify $pod after direct verification"
        [ "$before" = "$after" ] &&
            cmp -s "$out/direct-before.$pod.container" "$out/direct-after.$pod.container" ||
            fail "$pod changed identity during direct verification"
    done

    printf '{"owners":3,"seed_objects":32,"acknowledged_objects":%s,"acknowledged_ranges":%s,"verified_copies":%s}\n' \
        "$acknowledged" "$range_count" "$((3 * (32 + acknowledged)))" >"$out/direct.summary.json" ||
        fail 'Cannot write direct recovery summary'
    cat "$out/direct.summary.json"
)
