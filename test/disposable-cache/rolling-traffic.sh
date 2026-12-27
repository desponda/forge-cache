# The rolling drill uses quorum-probe-v1 record 17. All three dependencies
# map to unchanged CAS slot 2 of four and total 188805 logical bytes.
rolling_traffic_receipt() {
    printf '{"count":1,"first":17,"missing_records":0,"mode":"%s","port":%s,"refused_action_reads":0,"refused_action_updates":0,"refused_blob_writes":0,"refused_first":null,"retryable_presence_probes":0,"schema":"forge-quorum-probe-v1","verified_bytes":188805,"verified_records":1}' "$1" "$2"
}

rolling_traffic_tick() {
    local tick rest
    read -r tick rest </proc/uptime || return 1
    [[ $tick =~ ^[0-9]+\.[0-9]{2}$ ]] || return 1
    printf '%s\n' "${tick/./}"
}

# The foreground timeout publishes its identity after launch. Only record
# overlap if the same direct Bazel child is live on both sides of a probe.
rolling_traffic_active() {
    local dir=$1 label= pid= birth= children child child_state child_parent child_birth
    if [[ -r $dir/build ]] && { read -r label pid birth <"$dir/build"; } 2>/dev/null &&
        [[ $pid =~ ^[1-9][0-9]*$ && $birth =~ ^[0-9]+$ ]] &&
        child_stat "$pid" && [[ $child_birth == "$birth" && $child_state != [ZXx] ]] &&
        children=$(<"/proc/$pid/task/$pid/children") 2>/dev/null &&
        [[ $children =~ ^([1-9][0-9]*)[[:space:]]*$ ]]; then
        child=${BASH_REMATCH[1]}
        if child_stat "$child" && [[ $child_parent == "$pid" && $child_state != [ZXx] ]]; then
            printf '%s:%s:%s\n' "$label" "$child" "$child_birth"
            return
        fi
    fi
    printf '%s\n' -
}

rolling_traffic_worker() {
    local probe=$1 port=$2 dir=$3 lane=$4 seq start end before after opening closing rc receipt
    receipt=$(rolling_traffic_receipt verify "$port")
    for ((seq = 1; seq <= 1800; seq++)); do
        before=$(<"$dir/state")
        [[ $before != done ]] || return 0
        opening=$(rolling_traffic_active "$dir")
        start=$(rolling_traffic_tick)
        rc=0
        (ulimit -f 8; exec timeout --foreground -k 1s 5s "$probe" verify "$port" 17 1) \
            >"$dir/$lane.last.out" 2>"$dir/$lane.last.err" || rc=$?
        end=$(rolling_traffic_tick)
        closing=$(rolling_traffic_active "$dir")
        after=$(<"$dir/state")
        if ((rc)) || [[ -s $dir/$lane.last.err || $(<"$dir/$lane.last.out") != "$receipt" ]] ||
            [[ $(wc -l <"$dir/$lane.last.out") != 1 || $(wc -c <"$dir/$lane.last.out") != $((${#receipt} + 1)) ]]; then
            printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$seq" "$start" "$end" "$before" "$after" "$rc" \
                >"$dir/$lane.failure"
            return 1
        fi
        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
            "$seq" "$start" "$end" "$before" "$after" "$opening" "$closing" "$receipt" \
            >>"$dir/$lane.tsv"
        if [[ $before == "$after" && ! -e $dir/$lane.$before ]]; then
            : >"$dir/$lane.$before"
        fi
        sleep .1
    done
    printf 'Exceeded foreground sample budget on %s\n' "$lane" >&2
    return 1
}

rolling_traffic_mark() {
    [[ $traffic_probe ]] || return 0
    local label=$1 edge=$2 dir=$run/traffic
    case "$label" in loss-healthy-bazel|refill-bazel) ;; *) return 0 ;; esac
    printf '%s\t%s\t%s\n' "${label%-bazel}" "$edge" "$(rolling_traffic_tick)" >>"$dir/bazel.tsv"
    if [[ $edge == begin ]]; then
        printf '%s %s %s\n' "${label%-bazel}" "${jobs[9]}" "${births[9]}" >"$dir/build.next"
        mv -f -- "$dir/build.next" "$dir/build"
    else
        rm -- "$dir/build"
    fi
}

rolling_traffic_state() {
    local dir=$run/traffic state=$1
    printf '%s\n' "$state" >"$dir/next"
    mv -f -- "$dir/next" "$dir/state"
}

rolling_traffic_checkpoint() {
    [[ $traffic_probe ]] || return 0
    local state=$1 dir=$run/traffic deadline=$((SECONDS + 10))
    rolling_traffic_state "$state"
    while ((SECONDS < deadline)); do
        same_child "${jobs[10]}" "${births[10]}" && same_child "${jobs[11]}" "${births[11]}" ||
            fail "foreground reader exited at $state"
        if [[ -f $dir/edge-a.$state && -f $dir/edge-b.$state ]]; then return; fi
        sleep .05
    done
    fail "both edges must verify bytes in $state"
}

rolling_traffic_begin() {
    [[ $traffic_probe ]] || return 0
    local dir=$run/traffic
    mkdir -- "$dir"
    command_to traffic-seed 20s "$traffic_probe" seed "$base" 17 1
    [[ ! -s $run/traffic-seed.err &&
        $(<"$run/traffic-seed.out") == "$(rolling_traffic_receipt seed "$base")" ]] ||
        fail 'unexpected traffic seed receipt'
    command_to traffic-owner 20s "$traffic_probe" owner-audit "$((base + 4))" 17 1
    local owner_report
    owner_report=$(printf '{"count":1,"first":17,"missing_actions":1,"mode":"owner-audit","owner_identity":"%s","port":%s,"schema":"forge-quorum-probe-v1","verified_blobs":3,"verified_bytes":188805,"verified_records":1}' \
        "${pins[4]}" "$((base + 4))")
    [[ ! -s $run/traffic-owner.err && $(<"$run/traffic-owner.out") == "$owner_report" ]] ||
        fail 'foreground record is not present on the expected pinned survivor'
    rolling_traffic_state baseline
    launch 10 "$dir/edge-a.stdout" "$dir/edge-a.stderr" timeout -k 2s 240s "${clean[@]}" \
        /bin/bash "$here/rolling-traffic.sh" "$traffic_probe" "$base" "$dir" edge-a
    launch 11 "$dir/edge-b.stdout" "$dir/edge-b.stderr" timeout -k 2s 240s "${clean[@]}" \
        /bin/bash "$here/rolling-traffic.sh" "$traffic_probe" "$((base + 1))" "$dir" edge-b
    rolling_traffic_checkpoint baseline
}

# All probes are counted. Require a full request strictly inside each marked
# Bazel invocation (uptime ticks are 10 ms), and at least one full request in
# each observed placement state. Samples crossing a state change still count.
rolling_traffic_audit() {
    local marks=$1 ledger=$2 port=$3
    awk -F '\t' -v port="$port" -v receipt="$(rolling_traffic_receipt verify "$port")" '
        function decimal(text) { return text ~ /^[0-9]+$/ && length(text) <= 12 }
        BEGIN {
            n = split("baseline outage prepared mixed promoted refilled done", states, " ")
            for (i = 1; i <= n; i++) rank[states[i]] = i
            required = split("loss-healthy:begin loss-healthy:end refill:begin refill:end", keys, " ")
        }
        FILENAME == ARGV[1] {
            boundaries++
            if (boundaries > required || NF != 3 || ($1 ":" $2) != keys[boundaries] ||
                !decimal($3) || (boundaries > 1 && $3 + 0 <= previous_mark)) {
                bad = 1
                exit 1
            }
            previous_mark = marks[$1, $2] = $3 + 0
            next
        }
        {
            # Check before indexing: an awk lookup creates a missing array entry.
            if (boundaries != required || ++rows > 1800) {
                bad = 1
                exit 1
            }
            s = rank[$4]; e = rank[$5]
            if (NF != 8 || ("x" $1) != ("x" rows) || !decimal($2) || !decimal($3) ||
                $3 < $2 || $3 - $2 > 600 || !s || s >= n || e < s ||
                (rows > 1 && ($2 < last || $2 - last > 200 || s < last_state)) ||
                ($6 != "-" && $6 !~ /^(loss-healthy|refill):[1-9][0-9]*:[0-9]+$/) ||
                ($7 != "-" && $7 !~ /^(loss-healthy|refill):[1-9][0-9]*:[0-9]+$/) ||
                $8 != receipt) bad = 1
            last = $3; last_state = e
            if (s == e) observed[$4]++
            if (s == rank["outage"] && e == s && $6 == $7 && $6 ~ /^loss-healthy:/ && $2 > marks["loss-healthy", "begin"] &&
                $3 < marks["loss-healthy", "end"]) overlap["loss-healthy"]++
            if (s == rank["promoted"] && e == s && $6 == $7 && $6 ~ /^refill:/ && $2 > marks["refill", "begin"] &&
                $3 < marks["refill", "end"]) overlap["refill"]++
        }
        END {
            if (boundaries != required || !overlap["loss-healthy"] || !overlap["refill"]) bad = 1
            for (i = 1; i < n; i++) if (!observed[states[i]]) bad = 1
            if (bad) exit 1
            printf "port=%s verified_probes=%d outage_build_overlap=%d refill_build_overlap=%d\n",
                port, rows, overlap["loss-healthy"], overlap["refill"]
        }
    ' "$marks" "$ledger"
}

rolling_traffic_finish() {
    [[ $traffic_probe ]] || return 0
    local slot dir=$run/traffic deadline=$((SECONDS + 10)) rc lane
    rolling_traffic_state done
    for slot in 10 11; do
        while same_child "${jobs[slot]}" "${births[slot]}" && ((SECONDS < deadline)); do sleep .05; done
        same_child "${jobs[slot]}" "${births[slot]}" && fail 'foreground reader did not stop'
        rc=0
        wait "${jobs[slot]}" || rc=$?
        unset 'jobs[slot]'
        ((rc == 0)) || fail "foreground reader exited $rc"
    done
    for lane in edge-a edge-b; do
        slot=0
        if [[ $lane == edge-b ]]; then slot=1; fi
        [[ ! -e $dir/$lane.failure ]] &&
            rolling_traffic_audit "$dir/bazel.tsv" "$dir/$lane.tsv" "$((base + slot))" \
                >"$dir/$lane.summary" || fail "$lane lacks clean foreground overlap"
        cat -- "$dir/$lane.summary"
    done
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    set -euo pipefail
    source "$(dirname -- "$0")/child.sh"
    rolling_traffic_worker "$@"
fi
