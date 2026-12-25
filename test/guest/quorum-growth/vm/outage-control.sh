#!/bin/sh
# Source after outage.sh in the ten-guest repair runner in place of faults.sh.
# The controller requests each transition through mark; only the host
# publishes markers on the read-only share. The host must independently
# match the terminal role witnesses to their original guest boots.

outage_control_request() {
    outage_scan /host
    [ "$outage_count" = "$2" ] && [ "$outage_stop" = 0 ] ||
        fail "unexpected guest outage markers before $1"
    outage_request_end=$(seconds) || fail 'cannot read outage clock'
    outage_request_end=$((outage_request_end + $3))
    mark "fault_request stage=$1"
    while :; do
        outage_budget
        outage_now=$(seconds) || fail 'cannot read outage clock'
        [ "$outage_now" -lt "$outage_request_end" ] || fail "guest outage $1 confirmation deadline"
        outage_scan /host
        [ "$outage_count" -le "$(($2 + 2))" ] && [ "$outage_stop" = 0 ] ||
            fail "guest outage markers advanced past $1"
        [ "$outage_count" -lt "$(($2 + 2))" ] || return 0
        sleep .2
    done
}

outage_control_read() {
    launch "$1" 8192 /host/etcdctl --endpoints="http://198.51.100.$(($2 + 1)):$((19200 + $2))" \
        --dial-timeout=1s --command-timeout=2s --write-out=json \
        get /forge/v1/config --consistency=l --limit=2
    collect "$1" 4 8192
    [ "$collected" -eq 0 ] || return 0
    awk -v expected="$outage_config_value" '
        function field(name, value, pattern, token, rest) {
            pattern = "\"" name "\"[[:space:]]*:[[:space:]]*" value
            if (!match($0, pattern)) return ""
            token = substr($0, RSTART, RLENGTH)
            rest = substr($0, RSTART + RLENGTH)
            if (rest ~ pattern) return ""
            sub(/^[^:]*:[[:space:]]*/, "", token)
            sub(/[,}]$/, "", token)
            return token
        }
        NR == 1 && /"count":[[:space:]]*1[,}]/ &&
            /"key":[[:space:]]*"L2ZvcmdlL3YxL2NvbmZpZw=="/ &&
            !/"more":[[:space:]]*true/ {
            cluster = field("cluster_id", "[1-9][0-9]*[,}]")
            member = field("member_id", "[1-9][0-9]*[,}]")
            config = field("value", "\"[A-Za-z0-9+/=]+\"")
        }
        END {
            if (NR != 1 || cluster == "" || member == "" ||
                length(cluster) > 20 || length(member) > 20 || config != "\"" expected "\"") exit 1
            printf "cluster=%s member=%s\n", cluster, member
        }' "$out/$1.out" >"$out/$1.identity" ||
        fail "wrong CONFIG or voter identity at $1"
}

outage_control_fence() {
    outage_fence_stage=$1
    shift
    outage_fence_end=$(seconds) || fail 'cannot read voter fence clock'
    outage_fence_end=$((outage_fence_end + 15))
    outage_attempt=0
    while :; do
        outage_attempt=$((outage_attempt + 1))
        for outage_slot in "$@"; do
            outage_budget
            outage_now=$(seconds) || fail 'cannot read voter fence clock'
            [ "$outage_now" -lt "$outage_fence_end" ] || fail "guest voter fence deadline at $outage_fence_stage"
            outage_job=guest-fault-$outage_fence_stage-voter-$outage_slot-$outage_attempt
            outage_control_read "$outage_job" "$outage_slot"
            [ "$collected" -eq 0 ] || break
            if [ "$outage_fence_stage" = before ]; then
                cp "$out/$outage_job.identity" "$out/guest-fault-voter-$outage_slot.identity"
            else
                cmp -s "$out/$outage_job.identity" "$out/guest-fault-voter-$outage_slot.identity" ||
                    fail "voter $outage_slot changed cluster or member identity at $outage_fence_stage"
            fi
        done
        if [ "$collected" -eq 0 ]; then
            outage_budget
            outage_now=$(seconds) || fail 'cannot read voter fence clock'
            [ "$outage_now" -lt "$outage_fence_end" ] || fail "late guest voter fence at $outage_fence_stage"
            mark "fault_voter_fence stage=$outage_fence_stage voters=$#"
            return 0
        fi
        [ "$outage_attempt" -lt 12 ] || fail "no linearizable guest voter fence at $outage_fence_stage"
        sleep .2
    done
}

outage_pin_config() {
    outage_config_file=$out/$1.bin
    [ -s "$outage_config_file" ] && [ "$(wc -c <"$outage_config_file")" -le 4096 ] ||
        fail "missing guest CONFIG at $1"
    outage_config_value=$(base64 <"$outage_config_file") || fail 'cannot encode guest CONFIG'
    outage_config_value=$(printf '%s' "$outage_config_value" | tr -d '\n')
}

disconnect_pair() {
    [ "$#" = 0 ] && [ "$remote" = 1 ] && [ "${repair:-0}" = 1 ] &&
        [ -z "${outage_control_state-}" ] || fail 'expected a fresh ten-guest repair fault'
    if [ -n "${loss_order-}" ]; then
        outage_pin_config route-pending
    else
        outage_pin_config route-committed
    fi
    outage_control_fence before 1 2 3
    awk '
        NR == 1 { cluster = $1 }
        NF != 2 || $1 != cluster || seen[$2]++ { bad = 1 }
        END { exit !(NR == 3 && !bad) }
    ' "$out/guest-fault-voter-1.identity" "$out/guest-fault-voter-2.identity" \
        "$out/guest-fault-voter-3.identity" || fail 'expected three distinct guest voters in one cluster'
    outage_control_request offline 0 25
    outage_control_fence disconnected 1 2
    outage_control_state=offline
    mark 'fault_pair_disconnected owner=6 voter=3'
}

restore_owner() {
    [ "$#" = 0 ] && [ "${outage_control_state-}" = offline ] ||
        fail 'guest owner rejoin requires a confirmed pair outage'
    outage_control_request owner 2 30
    outage_control_state=owner
    mark 'fault_owner_rejoined owner=6 role=guest-owner-6 port=19106'
}

restore_voter() {
    [ "$#" = 0 ] && [ "${outage_control_state-}" = owner ] ||
        fail 'guest voter must rejoin after the owner'
    outage_control_request voter 4 65
    outage_control_fence rejoined 1 2 3
    outage_control_state=voter
    mark 'fault_voter_rejoined voter=3 role=guest-voter-3 port=19203'
}
