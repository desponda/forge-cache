#!/bin/sh
# Source in the loopback quorum-growth runner after its supervision helpers.
# After disconnect_pair, call restore_owner and restore_voter once each
# (either order). Final shutdown uses owner-6-rejoined and voter-3-rejoined
# in place of owner-6 and voter-3. Reuse the runner's normal TERM checks.

fault_read_config() {
    launch "$1" 8192 /host/etcdctl --endpoints="http://127.0.0.1:$((19200 + $2))" \
        --dial-timeout=1s --command-timeout=2s --write-out=json \
        get /forge/v1/config --consistency=l --limit=2
    collect "$1" 4 8192
    fault_read_ok=0
    [ "$collected" -eq 0 ] || return 0
    # Keep uint64 IDs as text throughout, including across awk comparisons.
    # A successful empty read or a probe of a different key is invalid.
    awk '
        function id(name, pattern, token, rest) {
            pattern = "\"" name "\"[[:space:]]*:[[:space:]]*[1-9][0-9]*[,}]"
            if (!match($0, pattern)) return ""
            token = substr($0, RSTART, RLENGTH)
            rest = substr($0, RSTART + RLENGTH)
            if (rest ~ pattern) return ""
            sub(/^.*:[[:space:]]*/, "", token)
            sub(/[,}]$/, "", token)
            if (length(token) > 20) return ""
            return token
        }
        NR == 1 && /"count":[[:space:]]*1[,}]/ &&
            /"key":[[:space:]]*"L2ZvcmdlL3YxL2NvbmZpZw=="/ &&
            !/"more":[[:space:]]*true/ {
            cluster = id("cluster_id")
            member = id("member_id")
        }
        END {
            if (NR != 1 || cluster == "" || member == "") exit 1
            printf "cluster=%s member=%s\n", cluster, member
        }' "$out/$1.out" >"$out/$1.identity" ||
        fail "invalid linearizable CONFIG reply at $1"
    fault_read_ok=1
}

fault_fence() {
    fault_fence_stage=$1
    shift
    fault_fence_end=$(seconds) || fail 'cannot read voter fence clock'
    fault_fence_end=$((fault_fence_end + 15))
    fault_fence_attempt=0
    while :; do
        fault_fence_attempt=$((fault_fence_attempt + 1))
        fault_fence_ok=1
        for fault_slot in "$@"; do
            fault_now=$(seconds) || fail 'cannot read voter fence clock'
            [ "$fault_now" -lt "$fault_fence_end" ] && [ "$fault_now" -lt "$deadline" ] ||
                fail "voter fence deadline at $fault_fence_stage"
            fault_label=voter-$fault_slot
            if [ "$fault_fence_stage:$fault_slot" = rejoined:3 ]; then
                fault_label=voter-3-rejoined
            fi
            running "$fault_label" || fail "$fault_label exited before voter fence"
            fault_job=fault-$fault_fence_stage-voter-$fault_slot-$fault_fence_attempt
            fault_read_config "$fault_job" "$fault_slot"
            if [ "$fault_read_ok" = 0 ]; then
                fault_fence_ok=0
                break
            fi
            running "$fault_label" || fail "$fault_label exited during voter fence"
            if [ "$fault_fence_stage" = before ]; then
                mv "$out/$fault_job.identity" "$out/fault-voter-$fault_slot.identity"
            else
                cmp -s "$out/fault-voter-$fault_slot.identity" "$out/$fault_job.identity" ||
                    fail "$fault_label changed cluster or member identity at $fault_fence_stage"
            fi
        done
        if [ "$fault_fence_ok" = 1 ]; then
            fault_now=$(seconds) || fail 'cannot read voter fence clock'
            [ "$fault_now" -lt "$fault_fence_end" ] && [ "$fault_now" -lt "$deadline" ] ||
                fail "voter fence completed after deadline at $fault_fence_stage"
            mark "fault_voter_fence stage=$fault_fence_stage voters=$#"
            return
        fi
        [ "$fault_fence_attempt" -lt 12 ] || fail "no linearizable voter fence at $fault_fence_stage"
        sleep .2
    done
}

disconnect_pair() {
    [ "$#" = 0 ] && [ "$remote" = 0 ] && [ -z "${fault_pair_started-}" ] ||
        fail 'disconnect_pair requires a fresh loopback fault'
    fault_pair_started=1
    running owner-6 || fail 'owner-6 exited before requested fault'
    fault_fence before 1 2 3
    awk '
        NR == 1 { cluster = $1 }
        NF != 2 || $1 != cluster || seen[$2]++ { bad = 1 }
        END { exit !(NR == 3 && !bad) }
    ' "$out/fault-voter-1.identity" "$out/fault-voter-2.identity" "$out/fault-voter-3.identity" ||
        fail 'initial voter identity fence lacks one cluster with three members'
    stop_server owner-6 KILL 137
    stop_server voter-3 KILL 137
    fault_fence disconnected 1 2
    fault_owner_down=1 fault_voter_down=1
    mark 'fault_pair_disconnected owner=6 voter=3'
}

restore_owner() {
    [ "$#" = 0 ] && [ "$remote" = 0 ] && [ "${fault_owner_down-}" = 1 ] ||
        fail 'restore_owner requires the reaped owner-6 fault'
    [ -d /data/owner-6 ] && [ ! -L /data/owner-6 ] &&
        [ -f /data/owner-6/index.v1.redb ] && [ -s /data/owner-6/index.v1.redb ] &&
        [ ! -L /data/owner-6/index.v1.redb ] &&
        [ -f /data/owner-6/payload.v1.seg ] && [ ! -L /data/owner-6/payload.v1.seg ] ||
        fail 'owner-6 strict reopen requires the original index and segment'
    launch owner-6-rejoined 16384 env FORGE_REQUIRE_EXISTING_STORE=1 \
        FORGE_PREFILL_SOURCE=1 FORGE_MAX_BYTES=67108864 FORGE_MAX_OBJECTS=1024 FORGE_MAX_PARTS=4096 \
        /host/forge-service /data/owner-6 19106
    listener owner-6-rejoined 19106
    fault_owner_down=0
    mark 'fault_owner_rejoined owner=6 role=owner-6-rejoined port=19106'
}

restore_voter() {
    [ "$#" = 0 ] && [ "$remote" = 0 ] && [ "${fault_voter_down-}" = 1 ] ||
        fail 'restore_voter requires the reaped voter-3 fault'
    fault_voter_dir=/data/voter-3
    for fault_path in "$fault_voter_dir" "$fault_voter_dir/member" \
        "$fault_voter_dir/member/snap" "$fault_voter_dir/member/wal"; do
        [ -d "$fault_path" ] && [ ! -L "$fault_path" ] ||
            fail 'voter-3 strict reopen requires original data directories'
    done
    fault_backend=$fault_voter_dir/member/snap/db
    [ -f "$fault_backend" ] && [ -s "$fault_backend" ] && [ ! -L "$fault_backend" ] ||
        fail 'voter-3 strict reopen requires the original backend'
    (
        set +f
        for fault_wal in "$fault_voter_dir"/member/wal/*.wal; do
            if [ -f "$fault_wal" ] && [ -s "$fault_wal" ] && [ ! -L "$fault_wal" ]; then exit 0; fi
        done
        exit 1
    ) || fail 'voter-3 strict reopen requires a nonempty original WAL'
    fault_client=http://127.0.0.1:19203
    fault_peer=http://127.0.0.1:19303
    launch voter-3-rejoined 16384 /host/etcd \
        --name voter3 --data-dir "$fault_voter_dir" \
        --listen-client-urls "$fault_client" --advertise-client-urls "$fault_client" \
        --listen-peer-urls "$fault_peer" --initial-advertise-peer-urls "$fault_peer" \
        --initial-cluster "$peer_roster" --initial-cluster-token forge-quorum-growth-v1 \
        --initial-cluster-state existing --log-level warn --quota-backend-bytes 16777216 \
        --max-wals 2 --max-snapshots 2
    fault_fence rejoined 1 2 3
    fault_voter_down=0
    mark 'fault_voter_rejoined voter=3 role=voter-3-rejoined port=19203'
}
