# Sourced by the loopback growth runner. launch/complete must run in the
# supervising shell so their child identities are registered correctly.

debt_bytes() {
    # Pass octal escapes to the shell builtin. Binary data, including NUL,
    # stays in files and streams.
    debt_escapes=$(printf '%s\n' "$1" | awk '
        NR == 1 && $0 ~ /^[0-9a-f]+$/ && length($0) % 2 == 0 {
            digits = "0123456789abcdef"
            for (i = 1; i <= length($0); i += 2) {
                high = index(digits, substr($0, i, 1)) - 1
                low = index(digits, substr($0, i + 1, 1)) - 1
                printf "\\0%03o", 16 * high + low
            }
            good = 1
        }
        END { exit !(good && NR == 1) }
    ') || return 1
    printf '%b' "$debt_escapes"
}

debt_expect_pair() {
    # record::seal = version || SHA256(domain || version || framed key and
    # payload) || payload. The frame lengths are big-endian u64s.
    debt_key_length=$(printf '%016x' "$((${#1} / 2))") || return 1
    debt_value_length=$(printf '%016x' "$((${#2} / 2))") || return 1
    debt_bytes "$1" >"$3/key.bin" && debt_bytes "$2" >"$3/payload.bin" || return 1
    {
        printf 'forge-catalog-record\000\001' &&
        debt_bytes "$debt_key_length" && cat "$3/key.bin" &&
        debt_bytes "$debt_value_length" && cat "$3/payload.bin"
    } >"$3/seal-input.bin" || return 1
    debt_hash=$(sha256sum "$3/seal-input.bin") || return 1
    {
        printf '\001' && debt_bytes "${debt_hash%% *}" && cat "$3/payload.bin"
    } >"$3/sealed.bin" || return 1
    debt_key_b64=$(base64 <"$3/key.bin") && debt_value_b64=$(base64 <"$3/sealed.bin") || return 1
    printf '%s %s\n' "$debt_key_b64" "$(printf '%s' "$debt_value_b64" | tr -d '\n')"
}

debt_range_rows() {
    # Parse the flat etcdctl JSON range envelope and rows. Values and keys
    # are canonical base64 when compared to the independently sealed pairs.
    awk -v limit="$2" '
        function positive(s) { return s ~ /^[1-9][0-9]*$/ && length(s) <= 15 }
        function parse_row(s, fields, n, i, f, key, value, create, mod, version, lease) {
            n = split(s, fields, ",")
            for (i = 1; i <= n; i++) {
                f = fields[i]
                if (f ~ /^"key":"[a-zA-Z0-9+\/=]+"$/ && !length(key))
                    key = substr(f, 8, length(f) - 8)
                else if (f ~ /^"value":"[a-zA-Z0-9+\/=]+"$/ && !length(value))
                    value = substr(f, 10, length(f) - 10)
                else if (f ~ /^"create_revision":/ && !length(create)) create = substr(f, 19)
                else if (f ~ /^"mod_revision":/ && !length(mod)) mod = substr(f, 16)
                else if (f ~ /^"version":/ && !length(version)) version = substr(f, 11)
                else if (f == "\"lease\":0" && !lease) lease = 1
                else return 0
            }
            if (!length(key) || !length(value) || !positive(create) || !positive(mod) ||
                !positive(version) || mod + 0 < create + 0 || mod + 0 > revision + 0 || key in seen)
                return 0
            seen[key] = 1
            print key, value, create, mod, version
            return 1
        }
        NR == 1 {
            if ($0 ~ /[[:space:]]/) {
                pieces = split($0, quoted, "\"")
                for (i = 2; i <= pieces; i += 2)
                    if (quoted[i] ~ /[[:space:]]/) exit 1
                if ($0 ~ /[0-9][[:space:]]+[0-9]/) exit 1
                gsub(/[[:space:]]/, "")
            }
            if (!match($0, /^\{"header":\{[^{}]+\},"kvs":\[/)) exit 1
            head = substr($0, 1, RLENGTH)
            body = substr($0, RLENGTH + 1)
            sub(/^\{"header":\{/, "", head)
            sub(/\},"kvs":\[$/, "", head)
            n = split(head, fields, ",")
            for (i = 1; i <= n; i++) {
                if (fields[i] ~ /^"revision":/) {
                    if (length(revision)) exit 1
                    revision = substr(fields[i], 12)
                }
            }
            if (!positive(revision)) exit 1
            end = index(body, "]")
            suffix = substr(body, end + 1)
            if (!end || !sub(/^(,"more":false)?,"count":/, "", suffix) ||
                !sub(/\}$/, "", suffix) || !positive(suffix) || suffix + 0 > limit) exit 1
            rows = substr(body, 1, end - 1)
            if (!sub(/^\{/, "", rows) || !sub(/\}$/, "", rows)) exit 1
            total = split(rows, parts, /\},\{/)
            if (total != suffix + 0) exit 1
            print revision
            for (j = 1; j <= total; j++) if (!parse_row(parts[j])) exit 1
            good = 1
        }
        END { exit !(good && NR == 1) }
    ' "$1"
}

check_debt() {
    [ "$#" -eq 2 ] && [ "$remote" = 0 ] || fail 'expected loopback check_debt LABEL EXPECTED'
    case "$1" in ''|*[!a-zA-Z0-9_-]*) fail 'invalid debt audit label';; esac
    [ "${#1}" -le 48 ] || fail 'oversized debt audit label'
    case "$2" in 0|6) ;; *) fail 'expected zero or six repair rows';; esac
    debt_label=debt-$1 debt_expected=$2 debt_dir=$out/debt-$1
    mkdir "$debt_dir" || fail "cannot allocate $debt_label evidence"

    [ -f "$config" ] && [ ! -L "$config" ] &&
        head -c 4097 "$config" >"$debt_dir/bootstrap.bin" &&
        [ -s "$debt_dir/bootstrap.bin" ] && [ "$(wc -c <"$debt_dir/bootstrap.bin")" -le 4096 ] ||
        fail 'invalid bootstrap for debt audit'
    debt_base=$(sha256sum "$debt_dir/bootstrap.bin") || fail 'cannot hash bootstrap for debt audit'
    debt_base=${debt_base%% *}
    [ "$debt_base" = "$base" ] || fail 'bootstrap changed before debt audit'
    debt_count_payload=$(printf '%016x' "$debt_expected") || fail 'cannot encode debt count'
    debt_expect_pair 2f666f7267652f76312f64656274 "$debt_count_payload" "$debt_dir" \
        >"$debt_dir/queue.expected" || fail 'cannot seal expected debt count'
    : >"$debt_dir/receipts.expected"
    # IDs 256..261 from an independent guest-load-v1 replay. Every blob is
    # exactly 131072 bytes (the common big-endian suffix below).
    for debt_hash_id in \
        45f2a87ec942aed73678caca327402cfc9674989df3abd1fa6dcb02abf376cd3 \
        c9314b1e2f0a13348f9675b4aed0b384094c56f68e61a37dd9d2574272be1227 \
        e3f2408a335014f5fedb5a48a142ac555dd5a31c3c2c5ea9d9d9e00fa2316eee \
        e950c6089665acf1f65ec77e5ea3718b252f294cd14511f9aea1d422a69c6157 \
        b1729ece51b2ff46d6284e00e66f130d16dfcd83662b39e097d130813c402621 \
        70264fd68ecceef4a6279a9f6b2674833e120f3c4ceae514d724b5fd818d060e
    do
        debt_suffix=${debt_hash_id}0000000000020000
        if [ "$debt_expected" = 6 ]; then
            debt_expect_pair "2f666f7267652f76312f642f$debt_suffix" "$debt_base" "$debt_dir" \
                >>"$debt_dir/queue.expected" || fail 'cannot seal expected repair row'
        fi
        debt_expect_pair "2f666f7267652f76312f622f$debt_suffix" "$debt_base" "$debt_dir" \
            >>"$debt_dir/receipts.expected" || fail 'cannot seal expected blob receipt'
    done

    # This prefix contains the count and queue in one linearizable read.
    # Read the receipts at that exact revision for a consistent verdict.
    launch "$debt_label-queue" 8192 /host/etcdctl --endpoints="$endpoints" \
        --dial-timeout=1s --command-timeout=4s --write-out=json \
        get /forge/v1/d --prefix --consistency=l --limit=8
    complete "$debt_label-queue" 6 8192
    debt_range_rows "$out/$debt_label-queue.out" 8 >"$debt_dir/queue.rows" ||
        fail "invalid queue range for $debt_label"
    IFS= read -r debt_revision <"$debt_dir/queue.rows" || fail 'missing debt revision'
    awk 'NR > 1 {print $1, $2}' "$debt_dir/queue.rows" >"$debt_dir/queue.actual" &&
        sort "$debt_dir/queue.actual" >"$debt_dir/queue.actual.sorted" &&
        sort "$debt_dir/queue.expected" >"$debt_dir/queue.expected.sorted" &&
        cmp -s "$debt_dir/queue.actual.sorted" "$debt_dir/queue.expected.sorted" ||
        fail "queue keys, seals or counter differ for $debt_label"

    launch "$debt_label-receipts" 131072 /host/etcdctl --endpoints="$endpoints" \
        --dial-timeout=1s --command-timeout=4s --write-out=json \
        get /forge/v1/b/ --prefix --consistency=l --limit=512 --rev="$debt_revision"
    complete "$debt_label-receipts" 6 131072
    debt_range_rows "$out/$debt_label-receipts.out" 512 >"$debt_dir/receipts.rows" ||
        fail "invalid receipt range for $debt_label"
    awk -v revision="$debt_revision" '
        NR == FNR { expected[$1] = $2; next }
        FNR == 1 { if ($1 + 0 < revision + 0) bad = 1; next }
        $1 in expected {
            if ($2 != expected[$1] || $3 != $4 || $4 + 0 > revision + 0 || $5 != 1) bad = 1
            delete expected[$1]
            found++
        }
        END { exit !(found == 6 && !bad) }
    ' "$debt_dir/receipts.expected" "$debt_dir/receipts.rows" ||
        fail "missing, changed or unsealed blob receipt for $debt_label"

    mark "debt_verified label=$1 outstanding=$debt_expected receipts=6 revision=$debt_revision"
}
