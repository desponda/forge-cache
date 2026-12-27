#!/usr/bin/env bash
# Compare fresh GetActionResult proofs against one unchanged pinned owner.
set -euo pipefail
umask 077
export LC_ALL=C

usage() {
    cat <<'HELP'
Usage: proof-cost.sh ABS_FORGE_SERVICE ABS_QUORUM_PROBE ABS_SCRATCH

Run on quiet unprivileged Linux with Bash 4.4+, GNU coreutils and readable
/sys/class/net/lo/statistics/tx_bytes. The supplied binaries must support
disposable-router with FORGE_LOCAL_VERIFY=1 and quorum-probe action-hit.
Use a private writable scratch directory with at least 128 MiB free.

Seeds 32 records once, with one pinned standard owner running with local
verification enabled throughout. Reopens the same action authority for each
arm in default/local then local/default order. Each arm checks one action
before sampling and verifies the same 32 actions without downloading them.
A separate direct owner audit verifies the saved artifacts after all samples.

Each window brackets one action-hit subprocess. Loopback TX includes client,
router and owner traffic, connection setup, framing, acknowledgements, any
teardown inside the window and unrelated loopback traffic. Keep other traffic
off the interface. The deltas are aggregate bytes per completed window.
HELP
}
fail() { printf 'disposable proof cost: %s\n' "$*" >&2; exit 1; }

if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 3 ]]; then usage >&2; exit 2; fi
((BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4))) ||
    fail 'requires Bash 4.4 or later'
counter=/sys/class/net/lo/statistics/tx_bytes
[[ $(uname -s) == Linux && $EUID != 0 && -r $counter ]] ||
    fail 'requires unprivileged Linux with readable loopback counters'

forge=$1 probe=$2 scratch=$3
for executable in "$forge" "$probe"; do
    [[ $executable == /* && -f $executable && -x $executable ]] ||
        fail "expected an absolute executable path: $executable"
done
[[ $scratch == /* && -d $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an existing owned writable absolute directory'
scratch=$(realpath -e -- "$scratch")
[[ $scratch != / ]] || fail 'refusing the filesystem root as scratch'
available=$(df -Pk -- "$scratch" | awk 'END {print $4}')
[[ $available =~ ^[0-9]+$ ]] && ((available >= 131072)) || fail 'scratch needs 128 MiB free'
run=$(mktemp -d -- "$scratch/forge-disposable-proof-cost.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
mkdir -- "$run/"{home,tmp,owner,authority}
clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$run/home" TMPDIR="$run/tmp")
declare -A jobs=()
first=1 count=32
# quorum-probe-v1 fixture, three distinct payloads per record.
corpus_bytes=5480878

cleanup() {
    local rc=$? tag pid deadline
    trap - EXIT
    trap '' HUP INT TERM
    for tag in "${!jobs[@]}"; do kill -TERM "${jobs[$tag]}" 2>/dev/null || :; done
    deadline=$((SECONDS + 35))
    for tag in "${!jobs[@]}"; do
        pid=${jobs[$tag]}
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            kill -KILL "$pid" 2>/dev/null || :
            rc=1
            local hard_deadline=$((SECONDS + 2))
            while kill -0 "$pid" 2>/dev/null && ((SECONDS < hard_deadline)); do sleep .1; done
            if kill -0 "$pid" 2>/dev/null; then
                printf 'Process %s (%s) did not exit.\n' "$tag" "$pid" >&2
                continue
            fi
        fi
        wait "$pid" || rc=1
    done
    if ((rc)); then printf 'Evidence retained at %s\n' "$run" >&2; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' HUP TERM

# Use the listener already bound by the child. No allocate/close/rebind window.
start() {
    local tag=$1 log=$2 pid deadline line
    shift 2
    # Limit the diagnostic streams separately from owner payload and index files.
    "${clean[@]}" "$@" \
        > >(dd bs=4096 iflag=count_bytes count=131073 status=none >"$run/$log.stdout") \
        2> >(dd bs=4096 iflag=count_bytes count=131073 status=none >"$run/$log.stderr") &
    pid=$!
    jobs[$tag]=$pid
    deadline=$((SECONDS + 20))
    while ((SECONDS < deadline)); do
        kill -0 "$pid" 2>/dev/null || fail "$log exited during startup"
        if [[ -s $run/$log.stdout ]] && IFS= read -r line <"$run/$log.stdout"; then
            [[ $line =~ ^127\.0\.0\.1:([1-9][0-9]{0,4})$ ]] || fail "$log announced an invalid listener"
            port=${BASH_REMATCH[1]}
            ((port <= 65535)) || fail "$log announced an invalid port"
            return
        fi
        sleep .1
    done
    fail "$log did not announce readiness"
}

stop() {
    local tag=$1 pid=${jobs[$1]} deadline=$((SECONDS + 35))
    kill -TERM "$pid" || fail "$tag exited before stop"
    while kill -0 "$pid" 2>/dev/null; do
        ((SECONDS < deadline)) || fail "$tag did not stop"
        sleep .1
    done
    unset 'jobs[$tag]'
    wait "$pid" || fail "$tag did not stop cleanly"
}

operator() {
    local log=$1
    shift
    timeout -k 2s 20s "${clean[@]}" "$@" \
        >"$run/$log.stdout" 2>"$run/$log.stderr" || fail "$log failed"
}

probe_run() {
    local log=$1
    shift
    (ulimit -f 64; exec timeout -k 2s 60s "${clean[@]}" "$probe" "$@") \
        >"$run/$log.json" 2>"$run/$log.stderr" || fail "$log failed"
    [[ ! -s $run/$log.stderr ]] || fail "$log produced unexpected stderr"
}

# A probe receipt is a flat JSON object with no escaped strings. Match the
# required fields independently of order and refuse duplicate keys.
check_report() {
    local log=$1 mode=$2 endpoint=$3 records=$4 bytes=$5 pin=${6-}
    awk -v mode="$mode" -v port="$endpoint" -v first="$first" -v count="$records" \
        -v bytes="$bytes" -v pin="$pin" '
        BEGIN {
            want["schema"] = "\"forge-quorum-probe-v1\""
            want["mode"] = "\"" mode "\""
            want["port"] = port
            want["first"] = first
            want["count"] = count
            want["verified_records"] = count
            want["verified_bytes"] = bytes
            if (mode == "owner-audit") {
                want["owner_identity"] = "\"" pin "\""
                want["verified_blobs"] = count * 3
                want["missing_actions"] = count
            } else {
                optional["missing_records"] = optional["retryable_presence_probes"] = 0
                optional["refused_blob_writes"] = optional["refused_action_updates"] = 0
                optional["refused_action_reads"] = 0
                optional["refused_first"] = "null"
            }
        }
        NR == 1 && /^\{.*\}$/ {
            n = split(substr($0, 2, length($0) - 2), fields, ",")
            for (i = 1; i <= n; i++) {
                if (split(fields[i], pair, ":") != 2) exit 1
                for (j = 1; j <= 2; j++) {
                    sub(/^[[:space:]]+/, "", pair[j])
                    sub(/[[:space:]]+$/, "", pair[j])
                }
                if (pair[1] !~ /^"[a-z_]+"$/) exit 1
                key = substr(pair[1], 2, length(pair[1]) - 2)
                if (seen[key]++) exit 1
                if (key in want) {
                    if ("x" pair[2] != "x" want[key]) exit 1
                    delete want[key]
                } else if (!(key in optional) || "x" pair[2] != "x" optional[key]) exit 1
            }
            for (key in want) exit 1
            valid = 1
        }
        END { if (NR != 1 || !valid) exit 1 }
    ' "$run/$log.json" || fail "$log receipt did not match the exact workload"
}

tx_bytes() {
    local value
    IFS= read -r value <"$counter" || fail 'cannot read loopback TX counter'
    # Limit to 18 decimal digits so subtraction fits signed Bash arithmetic.
    [[ $value =~ ^(0|[1-9][0-9]{0,17})$ ]] || fail 'invalid or oversized loopback TX counter'
    printf '%s\n' "$value"
}

sha256sum -- "$forge" "$probe" >"$run/executables.sha256"
operator prepare "$forge" prepare-member "$run/owner"
[[ $(wc -l <"$run/prepare.stdout") -eq 1 ]] &&
    grep -Exq '[0-9a-f]{64}' "$run/prepare.stdout" || fail 'invalid prepared owner pin'
IFS= read -r owner_pin <"$run/prepare.stdout"
start owner owner FORGE_REQUIRE_EXISTING_STORE=1 FORGE_LOCAL_VERIFY=1 "$forge" "$run/owner" 0
owner_port=$port
operator enroll "$forge" disposable-init "$run/authority" "$owner_port"
start router seed-router "$forge" disposable-router "$run/authority" 0
probe_run seed seed "$port" "$first" "$count"
check_report seed seed "$port" "$count" "$corpus_bytes"
stop router

measurements=$run/loopback.tsv
printf 'round\tposition\tmode\tport\tfirst\tverified_records\tverified_download_bytes\ttx_before\ttx_after\ttx_bytes\n' >"$measurements"
last_after=0
measure() {
    local round=$1 position=$2 mode=$3 label="$1-$2-$3" before after
    local -a settings=()
    if [[ $mode == local ]]; then settings=(FORGE_LOCAL_VERIFY=1); fi
    start router "$label-router" "${settings[@]}" "$forge" disposable-router "$run/authority" 0
    probe_run "$label-warm" action-hit "$port" "$first" 1
    check_report "$label-warm" action-hit "$port" 1 0
    kill -0 "${jobs[owner]}" 2>/dev/null || fail 'owner exited before the sample'

    before=$(tx_bytes)
    probe_run "$label" action-hit "$port" "$first" "$count"
    after=$(tx_bytes)

    ((before >= last_after && after > before)) || fail "$label has a non-monotone or empty TX window"
    check_report "$label" action-hit "$port" "$count" 0
    kill -0 "${jobs[owner]}" 2>/dev/null || fail 'owner exited during the sample'
    printf '%s\t%s\t%s\t%s\t%s\t%s\t0\t%s\t%s\t%s\n' \
        "$round" "$position" "$mode" "$port" "$first" "$count" "$before" "$after" "$((after - before))" \
        >>"$measurements"
    last_after=$after
    stop router
}

measure 1 1 default
measure 1 2 local
measure 2 1 local
measure 2 2 default

probe_run owner-audit owner-audit "$owner_port" "$first" "$count"
check_report owner-audit owner-audit "$owner_port" "$count" "$corpus_bytes" "$owner_pin"
stop owner
sha256sum -c --status "$run/executables.sha256" || fail 'trial executable changed'
for file in "$run/"*.{stdout,stderr}; do
    (($(wc -c <"$file") <= 131072)) || fail 'oversized diagnostic'
done
cat -- "$measurements"
printf 'FORGE_DISPOSABLE_PROOF_COST_PASS %s\n' "$run"
