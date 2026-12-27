#!/bin/sh
# Controller for the same-disk rejoin phase. The host owns all fault markers.

repair_marker_seen() {
    [ -e "/host/$1" ] || [ -L "/host/$1" ]
}

repair_cut_unchanged() {
    snapshot_config "$1"
    cmp -s "$out/large-committed.bin" "$out/$1.bin" &&
        cmp -s "$out/large-committed.revision" "$out/$1.revision" &&
        [ "$(hash "$config")" = "$base" ] || fail 'repair changed CONFIG or bootstrap'
}

repair_read_snapshot() {
    head -c 16385 "$repair_raw" >"$repair_sample"
    [ "$(wc -c <"$repair_sample")" -le 16384 ] &&
        [ ! -s "$out/large-live-repair.err" ] || fail 'repair client capture exceeded bounds or wrote diagnostics'
}

repair_wait_gate() {
    while running large-live-repair; do
        if [ -f "$repair_raw" ]; then
            repair_read_snapshot
            if grep -Fxq "{\"event\":\"gate\",\"name\":\"$1\"}" "$repair_sample" &&
                [ "$(tail -c 1 "$repair_sample" | od -An -tx1 | tr -d ' ')" = 0a ]; then
                return
            fi
        fi
        [ "$(seconds)" -lt "$2" ] || fail "missing repair client gate $1"
        sleep .05
    done
    complete large-live-repair 1 16384
    fail "repair client exited before gate $1"
}

repair_report() {
    # Revalidate the complete captured prefix at every gate. Concurrent
    # RPCs can finish in either order inside their section.
    [ "$(tail -c 1 "$repair_sample" | od -An -tx1 | tr -d ' ')" = 0a ] ||
        fail 'repair client report is not newline terminated'
    if [ "$repair_lines" -gt 0 ]; then
        head -n "$repair_lines" "$repair_sample" >"$out/repair-client.previous" &&
            cmp -s "$out/repair-client.previous" "$repair_prefix" ||
            fail 'repair client changed its published prefix'
    fi
    awk -F, -v final="$1" '
        BEGIN {
            gate[1]="read-prefixes"; gate[2]="degraded-ack"; gate[3]="verified"
            stage=1
        }
        function shape(field,key) {
            return field ~ ("^\"" key "\":\"[a-z0-9-]+\"$")
        }
        function value(field) { sub(/^[^:]+:"/, "", field); sub(/"$/, "", field); return field }
        function want(phase,op,via,key,count) {
            if (done[phase,op,via,key]!=count) bad=1
        }
        function action_pair_done(phase) {
            return done[phase,"get_action","a","action"]==1 &&
                   done[phase,"get_action","b","action"]==1
        }
        /^\{"event":"gate",/ {
            if ($0!="{\"event\":\"gate\",\"name\":\"" gate[stage] "\"}") bad=1
            stage++
            next
        }
        {
            if (stage>final || NF!=11 || $1!="{\"event\":\"rpc\"" ||
                !shape($2,"phase") || (!shape($3,"op") && $3!="\"op\":\"get_action\"") ||
                !shape($4,"via") ||
                !shape($5,"key") || !shape($6,"sha256") || length($6)!=75 ||
                $6 !~ /^"sha256":"[0-9a-f]+"$/ || $7 !~ /^"size":[1-9][0-9]*$/ ||
                !shape(substr($11,1,length($11)-1),"result") || substr($11,length($11))!="}") {
                bad=1; next
            }
            phase=value($2); op=value($3); via=value($4); key=value($5)
            result=value(substr($11,1,length($11)-1))
            if (key=="file") {sha="34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3"; size=16777253}
            else if (key=="sidecar") {sha="0f937a9a7eac7bb4c14fe618262e0dae1ad285ac512ab097fd206cad6270231a"; size=97}
            else if (key=="repair") {sha="d2c8f26704626120a51e1ed82fbe08a10682198cf2d69412d88e08cde7758afc"; size=16777253}
            else if (key=="action") {sha="4e10cc9b54fad6b29bfb0b83360678707ece8874087bc062b7ea6a2259caa7a0"; size=89}
            else {bad=1; next}
            if (value($6)!=sha || $7!="\"size\":"size) bad=1
            router=(via=="a" || via=="b")
            if (router) {
                if ($8!="\"pin\":null" || (ports[via]!="" && ports[via]!=$10)) bad=1
                ports[via]=$10
            } else if (via !~ /^owner[456]$/ || $8 !~ /^"pin":"[0-9a-f]+"$/ ||
                       length($8)!=72 || value($8) ~ /^0+$/) bad=1
            if ($10 ~ /^"source_port":[1-9][0-9]*$/) {
                if (substr($10,15)+0>65535) bad=1
            } else if ($10!="\"source_port\":null" || (result=="verified" && op!="prove-pin") || router) bad=1
            if (op=="prove-pin" && $10!="\"source_port\":null") bad=1
            if ((stage==1 && phase!="warm") ||
                (stage==2 && phase !~ /^(cut|degraded|before-write|after-write)$/) ||
                (stage==3 && phase!="repaired")) bad=1
            # Require both action replies on the existing sessions before
            # the following routed reads or the degraded write.
            if (key=="action") {
                if (op!="get_action" || !router) bad=1
                if (stage==2 && (phase!="degraded" ||
                    done["cut","read","a","file"]!=1 || done["cut","read","b","file"]!=1)) bad=1
                if (stage==3 && (done["repaired","prove-pin","owner4","repair"]!=1 ||
                    done["repaired","read","owner4","file"]!=1 ||
                    done["repaired","read","owner4","sidecar"]!=1 ||
                    done["repaired","read","owner4","repair"]!=1)) bad=1
            } else if ((stage==1 || phase=="degraded" || (stage==3 && router)) &&
                       !action_pair_done(phase)) bad=1
            retry=(!router && op=="read" && (phase=="after-write" || phase=="repaired"))
            if (result=="transport" && retry && $9=="\"attempt\":1" &&
                !pending[phase,op,via,key] && !done[phase,op,via,key]) {
                pending[phase,op,via,key]=1
                next
            }
            if (result!="verified" || $9!="\"attempt\":"(pending[phase,op,via,key]?2:1)) bad=1
            delete pending[phase,op,via,key]
            done[phase,op,via,key]++
            total[stage]++
        }
        END {
            if (stage!=final+1 || total[1]!=10 || (final>=2 && total[2]!=14) ||
                (final>=3 && total[3]!=11)) bad=1
            for (i in pending) bad=1
            for (r=1; r<=2; r++) {
                via=r==1?"a":"b"
                want("warm","get_action",via,"action",1)
                want("warm","read",via,"file",3); want("warm","read",via,"sidecar",1)
                if (final>=2) {
                    want("cut","read",via,"file",1)
                    want("degraded","get_action",via,"action",1)
                    want("degraded","read",via,"file",1); want("degraded","read",via,"sidecar",1)
                }
                if (final>=3) {
                    want("repaired","get_action",via,"action",1)
                    want("repaired","read",via,"file",1); want("repaired","read",via,"sidecar",1)
                }
            }
            if (final>=2) {
                want("before-write","missing","owner5","repair",1)
                want("before-write","missing","owner6","repair",1)
                want("degraded","write","a","repair",1)
                want("after-write","read","owner5","repair",1)
                want("after-write","read","owner6","repair",1)
                want("after-write","read","b","repair",1)
            }
            if (final>=3) {
                want("repaired","prove-pin","owner4","repair",1)
                want("repaired","read","owner4","file",1)
                want("repaired","read","owner4","sidecar",1)
                want("repaired","read","owner4","repair",1)
                want("repaired","read","a","repair",1)
            }
            exit bad
        }
    ' "$repair_sample" || fail "invalid $2 client records"
    tail -n "+$((repair_lines+1))" "$repair_sample" >"$out/$2.out"
    report "$2"
    cp "$repair_sample" "$repair_prefix"
    repair_lines=$(wc -l <"$repair_prefix")
}

# The sealed count and all queue rows come from one linearizable range.
# Check the uploaded blob receipt at that revision, including its seal.
repair_check_ticket() {
    repair_tag=$1 repair_expected=$2 repair_evidence=$out/$1-ledger
    repair_blob=d2c8f26704626120a51e1ed82fbe08a10682198cf2d69412d88e08cde7758afc0000000001000025
    mkdir "$repair_evidence"
    debt_expect_pair 2f666f7267652f76312f64656274 "$(printf '%016x' "$repair_expected")" "$repair_evidence" \
        >"$repair_evidence/queue.expected" || fail 'could not encode sealed debt count'
    if [ "$repair_expected" = 1 ]; then
        debt_expect_pair "2f666f7267652f76312f642f$repair_blob" "$base" "$repair_evidence" \
             >>"$repair_evidence/queue.expected" || fail 'could not encode exact repair ticket'
    fi
    debt_expect_pair "2f666f7267652f76312f622f$repair_blob" "$base" "$repair_evidence" \
        >"$repair_evidence/blob.expected" || fail 'could not encode exact repair blob'
    launch "$repair_tag-queue" 8192 /host/etcdctl --endpoints="$endpoints" --dial-timeout=1s \
        --command-timeout=4s --write-out=json get /forge/v1/d --prefix --consistency=l --limit=3
    complete "$repair_tag-queue" 6 8192
    debt_range_rows "$out/$repair_tag-queue.out" 3 >"$repair_evidence/queue.rows" || fail 'invalid repair queue range'
    repair_ledger_rev=$(head -n 1 "$repair_evidence/queue.rows")
    awk 'NR>1 { print $1, $2 }' "$repair_evidence/queue.rows" | sort >"$repair_evidence/queue.actual"
    sort "$repair_evidence/queue.expected" >"$repair_evidence/queue.sorted"
    cmp -s "$repair_evidence/queue.actual" "$repair_evidence/queue.sorted" || fail 'wrong sealed repair count or ticket'

    # The immutable receipt must keep its publication revision after repair.
    if [ "$repair_expected" = 1 ]; then
        repair_ticket_key=$(awk 'NR==2 {print $1}' "$repair_evidence/queue.expected")
        repair_publication_rev=$(awk -v ticket="$repair_ticket_key" '
            $1==ticket && $3==$4 && $5==1 {print $4; seen++}
            END {if (seen!=1) exit 1}
        ' "$repair_evidence/queue.rows") || fail 'repair ticket is not a fresh immutable row'
    fi
    [ -n "${repair_publication_rev:-}" ] || fail 'missing upload publication revision'
    launch "$repair_tag-receipts" 8192 /host/etcdctl --endpoints="$endpoints" --dial-timeout=1s \
        --command-timeout=4s --write-out=json get /forge/v1/b/ --prefix --consistency=l \
        --limit=6 --rev="$repair_ledger_rev"
    complete "$repair_tag-receipts" 6 8192
    debt_range_rows "$out/$repair_tag-receipts.out" 6 >"$repair_evidence/blob.rows" || fail 'invalid repair receipt range'
    awk -v rev="$repair_ledger_rev" -v publication="$repair_publication_rev" '
        NR==1 {key=$1; value=$2; next}
        FNR==1 {if ($1+0<rev+0) bad=1; next}
        $1==key {
            if ($2!=value || $3!=$4 || $4+0>rev+0 || $5!=1 || $4!=publication) bad=1
            seen++
        }
        END {exit (bad || seen!=1 || FNR!=6)}
    ' "$repair_evidence/blob.expected" "$repair_evidence/blob.rows" || fail 'wrong sealed immutable upload receipt'
    mark "live_repair_debt verified=$repair_expected receipts=5 ledger_revision=$repair_ledger_rev"
}

# Copy the sole valid status row only after checking the fixed route and
# object count. While polling, a pending ticket may still be present.
repair_status_read() {
    catalog "$1" status
    complete "$1" "$2" 4096
    repair_status_prefix='{"aborts":0,"acks":2,"actions":1,"destination":null,"generation":2,"groups":[[19101,19102,19103],[19104,19105,19106]],"objects":5,"repairs":'
    repair_status_suffix=',"revision":'"$rev"',"state":"active","weight":null,"worker_revision":null}'
    [ "$(wc -l <"$out/$1.out")" -eq 1 ] || fail 'invalid repair status framing'
    repair_status=$(cat "$out/$1.out")
    case "$repair_status" in
        "${repair_status_prefix}0$repair_status_suffix") repair_pending=0 ;;
        "${repair_status_prefix}1$repair_status_suffix") repair_pending=1 ;;
        *) fail 'wrong repair status, catalog counters or placement' ;;
    esac
}

live_repair_controller() {
    for repair_marker in owner4-cut owner4-routes-closed owner4-rejoined owner4-routes-ready owner4-repair-complete; do
        ! repair_marker_seen "$repair_marker" || fail "stale $repair_marker"
    done
    repair_raw=$out/large-live-repair.out
    repair_sample=$out/repair-client.sample
    repair_prefix=$out/repair-client.prefix
    : >"$repair_prefix"
    repair_lines=0
    repair_started=$(seconds)
    launch large-live-repair 16384 /host/client large-live-repair "$config" "$out/large-committed.bin"
    repair_wait_gate read-prefixes "$((repair_started+52))"
    ! repair_marker_seen owner4-cut && ! repair_marker_seen owner4-routes-closed ||
        fail 'owner cut before warm report'
    repair_report 1 large-repair-warm

    repair_wait_gate degraded-ack "$((repair_started+104))"
    repair_rejoin_end=$(($(seconds)+65))
    repair_guest_deadline=$deadline
    if [ "$repair_rejoin_end" -lt "$deadline" ]; then deadline=$repair_rejoin_end; fi
    bounded_marker owner4-cut 1
    bounded_marker owner4-routes-closed 1
    ! repair_marker_seen owner4-rejoined && ! repair_marker_seen owner4-routes-ready ||
        fail 'owner rejoined before debt evidence'
    repair_report 2 large-repair-degraded
    repair_cut_unchanged large-debt-cut
    repair_check_ticket live-debt 1
    repair_status_read large-debt-status 8
    [ "$repair_pending" = 1 ] || fail 'degraded acknowledgement has no repair debt'
    report large-debt-status

    repair_remaining=$((repair_rejoin_end-$(seconds)))
    [ "$repair_remaining" -gt 0 ] || fail 'repair deadline before routes ready'
    bounded_marker owner4-routes-ready "$repair_remaining"
    bounded_marker owner4-rejoined 1
    repair_poll=0
    while :; do
        repair_remaining=$((repair_rejoin_end-$(seconds)))
        [ "$repair_remaining" -gt 0 ] && running large-live-repair ||
            fail 'repair debt did not drain before the client deadline'
        cmp -s "$repair_raw" "$repair_prefix" && ! repair_marker_seen owner4-repair-complete ||
            fail 'client advanced before repair evidence'
        repair_poll=$((repair_poll+1))
        repair_budget=$repair_remaining
        if [ "$repair_budget" -gt 8 ]; then repair_budget=8; fi
        repair_status_read "large-repair-poll-$repair_poll" "$repair_budget"
        [ "$repair_pending" = 1 ] || break
        sleep .25
    done
    repair_cut_unchanged large-repaired-cut
    repair_check_ticket live-repaired 0
    cmp -s "$repair_raw" "$repair_prefix" && ! repair_marker_seen owner4-repair-complete ||
        fail 'client advanced before repaired status'
    [ "$(seconds)" -lt "$repair_rejoin_end" ] || fail 'repair proof exceeded its deadline'
    cp "$out/large-repair-poll-$repair_poll.out" "$out/large-repaired-status.out"
    report large-repaired-status
    deadline=$repair_guest_deadline

    bounded_marker owner4-repair-complete "$((repair_rejoin_end-$(seconds)+2))"
    repair_remaining=$((repair_started+176-$(seconds)))
    [ "$repair_remaining" -gt 0 ] || fail 'repair client completion deadline'
    complete large-live-repair "$repair_remaining" 16384
    repair_read_snapshot
    repair_report 3 large-repair-final
}
