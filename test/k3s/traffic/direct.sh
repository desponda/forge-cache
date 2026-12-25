#!/bin/sh
# Sourced by run.sh after repair converges and verify_ledger writes ranges.
# Run guest-load on the control guest using its isolated owner links.

direct_recovery() (
    [ "$#" = 0 ] || fail 'Direct recovery takes no arguments'
    ledger=$out/overlap.ledger.csv
    ranges=$out/ranges
    [ -f "$ledger" ] && [ ! -L "$ledger" ] || fail 'Missing direct recovery ledger'
    [ -f "$ranges" ] && [ ! -L "$ranges" ] || fail 'Missing direct recovery ranges'
    checked_ranges=$(awk -v expected="${acked:-}" '
        function reject() {
            invalid = 1
            exit 1
        }
        BEGIN {
            if (expected !~ /^[1-9][0-9]*$/ || length(expected) > 3 || expected > 128)
                reject()
        }
        FILENAME == ARGV[1] {
            if (FNR == 1) {
                if (length($0) > 15 || $0 !~ /^[0-9]+,[0-9]+,[0-9]+,[0-9]+$/ ||
                    split($0, header, ",") != 4 || header[2] != expected)
                    reject()
                next
            }
            if (FNR > 129 || length($0) != 69 || $0 !~ /^1[0-9][0-9][0-9],[0-9a-f]+$/)
                reject()
            index_id = substr($0, 1, 4) + 0
            if (index_id < 1024 || index_id >= 1152 || index_id <= previous || ++seen > expected)
                reject()
            witness[seen] = previous = index_id
            next
        }
        {
            if (seen != expected || FNR > 128 || length($0) > 8 ||
                $0 !~ /^1[0-9][0-9][0-9] [1-9][0-9]*$/ ||
                $1 < 1024 || $1 + $2 > 1152 || (FNR > 1 && $1 <= end))
                reject()
            end = $1 + $2
            for (index_id = $1 + 0; index_id < end; index_id++)
                if (witness[++audited] != index_id)
                    reject()
            range[FNR] = $0
        }
        END {
            if (invalid || audited != expected) exit 1
            for (i = 1; i <= FNR; i++) print range[i]
        }' "$ledger" "$ranges") || fail 'Direct ranges do not match the acknowledged ledger'
    # The bounded awk result contains only validated decimal start/count pairs.
    # Use these same pairs for every owner without rereading the range file.
    set -- $checked_ranges
    range_count=$(($# / 2))

    direct_verify() {
        result="$out/direct.$pod.$1.$2"
        (
            ulimit -f 1024 || exit 1
            timeout -k 2 10 guest-load verify-owner "$port" "$1" "$2"
        ) >"$result.load.json" 2>"$result.load.stderr" ||
            fail "Direct verification failed on $pod for range $1 $2"
        validate load verify-owner "$port" "$1" "$2" <"$result.load.json" >/dev/null \
            2>"$result.validator.stderr" ||
            fail "Invalid direct receipt from $pod for range $1 $2"
    }

    direct_ranges() {
        while [ "$#" -gt 0 ]; do
            direct_verify "$1" "$2" || exit 1
            shift 2
        done
    }

    for port in 19101 19102 19103; do
        pod=forge-owner$((port - 19100))-0
        before=$(identity "$pod" direct-before) || fail "Cannot identify $pod before direct verification"
        direct_verify 0 32 || exit 1
        direct_ranges "$@"
        after=$(identity "$pod" direct-after) || fail "Cannot identify $pod after direct verification"
        [ "$before" = "$after" ] &&
            cmp -s "$out/direct-before.$pod.container" "$out/direct-after.$pod.container" ||
            fail "$pod changed identity during direct verification"
    done

    printf '{"owners":3,"seed_objects":32,"acknowledged_objects":%s,"acknowledged_ranges":%s,"verified_copies":%s}\n' \
        "$acked" "$range_count" "$((3 * (32 + acked)))" >"$out/direct.summary.json" ||
        fail 'Cannot write direct recovery summary'
    cat "$out/direct.summary.json"
)
