#!/bin/sh
# Isolated voter guest. Install owner.sh next to this script for supervision.
case "$0" in */*) here=${0%/*} ;; *) here=. ;; esac
. "$here/owner.sh"

role=voter label=VOTER
[ "$#" = 2 ] || fail 'usage: sh voter.sh SLOT fresh|reopen'
slot=$1 phase=$2
case "$slot" in [1-3]) ;; *) fail 'voter slot must be 1..3' ;; esac
case "$phase" in fresh|reopen) ;; *) fail 'invalid phase' ;; esac
address=198.51.100.$((slot+1))
subnet=198.51.100.0/24 prefix=24
endpoint=http://$address:$((19200+slot))
peer=http://$address:$((19300+slot))
topology='voter1=http://198.51.100.2:19301,voter2=http://198.51.100.3:19302,voter3=http://198.51.100.4:19303'
data=/data/etcd
identity=/data/quorum-voter.identity

strict_voter() {
    for path in "$data" "$data/member" "$data/member/snap" "$data/member/wal"; do
        directory "$path" || fail 'missing original voter directory'
    done
    regular "$data/member/snap/db" && [ -s "$data/member/snap/db" ] &&
        regular "$identity" && [ "$(wc -c <"$identity")" -le 256 ] ||
        fail 'strict reopen requires the original voter backend and receipt'
    awk -v slot="$slot" '
        NR == 1 && $0 !~ /^cluster=[1-9][0-9]* member=[1-9][0-9]*$/ {bad=1}
        NR >= 2 && NR <= 4 && $0 !~ ("^voter" (NR-1) "=[0-9a-f]+$") {bad=1}
        NR == 5 && $0 != ("slot=" slot) {bad=1}
        END {exit !(NR == 5 && !bad)}' "$identity" ||
        fail 'saved voter identity is malformed or has the wrong slot'
    (
        set +f
        for wal in "$data"/member/wal/*.wal; do
            if regular "$wal" && [ -s "$wal" ]; then exit 0; fi
        done
        exit 1
    ) || fail 'strict reopen requires a nonempty original WAL segment'
}

ctl() (
    # Limit only the short-lived client's capture, never etcd's data files.
    ulimit -f 16
    exec timeout -k 1 4 env -i LC_ALL=C TMPDIR=/run /host/etcdctl \
        --endpoints="$endpoint" --dial-timeout=1s --command-timeout=2s "$@"
)

capture_identity() {
    ctl endpoint health >"$scratch/ctl.out" 2>"$scratch/ctl.err" || return 1
    ctl --write-out=json endpoint status >"$scratch/ctl.out" 2>"$scratch/ctl.err" || return 1
    # Keep uint64 IDs as strings. awk's numeric conversion can lose low bits.
    awk '
        function identifier(key,    pattern, value) {
            pattern = "\"" key "\"[[:space:]]*:[[:space:]]*[0-9]+"
            if (!match($0, pattern)) return ""
            value = substr($0, RSTART, RLENGTH)
            sub(/^.*:[[:space:]]*/, "", value)
            if (length(value) > 20 || value !~ /^[1-9][0-9]*$/) return ""
            return value
        }
        NR == 1 {cluster=identifier("cluster_id"); member=identifier("member_id")}
        END {
            if (NR != 1 || cluster == "" || member == "") exit 1
            printf "cluster=%s member=%s\n", cluster, member
        }' "$scratch/ctl.out" >"$scratch/current" || return 1
    ctl --write-out=simple member list >"$scratch/ctl.out" 2>"$scratch/ctl.err" || return 1
    awk -F ', ' '
        {
            slot = substr($3, 6) + 0
            if (NF != 6 || $1 !~ /^[0-9a-f]+$/ || length($1) > 16 || $1 ~ /^0+$/ ||
                $2 != "started" || $3 !~ /^voter[123]$/ || $6 != "false" ||
                $4 != sprintf("http://198.51.100.%d:%d", slot + 1, 19300 + slot) ||
                $5 != sprintf("http://198.51.100.%d:%d", slot + 1, 19200 + slot) ||
                seen["id=" $1]++ || ids[slot] != "") bad=1
            ids[slot] = $1
        }
        END {
            if (NR != 3 || bad) exit 1
            for (i=1; i<=3; i++) printf "voter%d=%s\n", i, ids[i]
        }' "$scratch/ctl.out" >>"$scratch/current" || return 1
    printf 'slot=%s\n' "$slot" >>"$scratch/current"
}

start_voter() {
    if [ "$1" = fresh ]; then
        cluster_state=new
        mkdir "$data"
    else
        cluster_state=existing
        strict_voter
    fi
    start_daemon /host/etcd \
        --name "voter$slot" --data-dir "$data" \
        --listen-client-urls "$endpoint" --advertise-client-urls "$endpoint" \
        --listen-peer-urls "$peer" --initial-advertise-peer-urls "$peer" \
        --initial-cluster "$topology" --initial-cluster-token forge-quorum-growth-v1 \
        --initial-cluster-state "$cluster_state" --log-level warn --quota-backend-bytes 16777216 \
        --max-wals 2 --max-snapshots 2
    health_end=$(( $(seconds) + 45 ))
    until capture_identity; do
        budget
        [ "$(seconds)" -lt "$health_end" ] || fail 'healthy voter identity deadline'
        sleep .5
    done
    budget
    if [ "$1" = fresh ]; then
        # The scratch directory lives on another filesystem. Stage the identity
        # on ext4 so publication uses a same-filesystem rename.
        pending=$(mktemp /data/.quorum-voter.XXXXXX)
        cat "$scratch/current" >"$pending"
        mv "$pending" "$identity"
        timeout -k 1 5 sync || fail 'cannot sync voter identity'
    else
        cmp -s "$identity" "$scratch/current" || fail 'voter or cluster identity changed on reopen'
    fi
    printf 'VOTER_IDENTITY slot=%s phase=%s %s\n' "$slot" "$phase" "$(head -n 1 "$identity")"
}

[ -x /host/etcd ] && [ -x /host/etcdctl ] || fail 'missing /host/etcd or /host/etcdctl'
prepare
configure_link
run_role start_voter
