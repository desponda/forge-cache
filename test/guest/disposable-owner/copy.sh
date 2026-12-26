# Sourced by run.sh after actors.sh, workspace.sh, and ledger.sh.
# run_copy requires the started spare, marked voters and routers, the
# ordered member pins, and an empty private coordinator scratch directory.

_copy_claim() {
    local line count='[1-9][0-9]{0,14}' natural='(0|[1-9][0-9]{0,14})' expected
    (( $(wc -c <"$1") <= 4096 && $(wc -l <"$1") == 1 )) || return 1
    line=$(cat -- "$1") || return 1
    expected='^\{"aborts":0,"acks":2,"actions":'$count',"destination":null,"generation":2'
    expected+=',"groups":\[\[19101,19102,19103\]\],"objects":'$count',"rebuilding_slot":1,"repairs":'$natural
    expected+=',"revision":('$count'),"state":"rebuilding","weight":null,"worker_revision":('$count')\}$'
    [[ $line =~ $expected ]] || return 1
    local placement=${BASH_REMATCH[2]} worker=${BASH_REMATCH[3]}
    ((worker > placement)) || return 1
    printf '%s %s\n' "$placement" "$worker"
}

run_copy() {
    local now claiming finished before after
    local start_status=$run/during-start.status end_status=$run/during-end.status
    actors_prove
    now=$(_actor_clock) || die 'cannot read guest uptime'
    claiming=$((now + 20))
    finished=$((now + 150))
    actor_start rebuild copy 0 "${clean[@]}" FORGE_MIRROR_ACKS=2 \
        FORGE_PREFILL_MIB_PER_SECOND=1 FORGE_CLUSTER_SPOOL_DIR="$run/coordinator" \
        "$forge" quorum-replace "$config" 1 19102 "${pins[2]}" "${pins[4]}"

    # Selection and worker claim are separate transactions. Wait for both
    # before invoking either build. The only polling is for that first cut.
    while :; do
        _actor_live rebuild || die 'replacement exited before its claim; see actor-copy logs'
        now=$(_actor_clock) || die 'cannot read guest uptime'
        (( now < claiming )) || die 'replacement did not claim within 20 seconds'
        if quorum quorum-status >"$start_status" 2>"$run/during-start.err" &&
            before=$(_copy_claim "$start_status"); then
            now=$(_actor_clock) || die 'cannot read guest uptime'
            (( now < claiming )) || die 'replacement claim observation arrived too late'
            break
        fi
        sleep .1
    done

    actors_prove
    cat "$start_status"
    build during 19001 overlap 0 || die 'strict publication during replacement failed'
    build during-hit 19000 overlap 1 || die 'cross-router hit during replacement failed'
    quorum quorum-status >"$end_status" || die 'cannot observe replacement after the two builds'
    after=$(_copy_claim "$end_status") || die 'both builds did not finish during a claimed rebuild'
    [[ $before == "$after" ]] || die 'placement or worker claim changed across the two builds'
    actors_prove
    cat "$end_status"
    ledger_during

    now=$(_actor_clock) || die 'cannot read guest uptime'
    (( now < finished )) || die 'replacement exceeded its 150-second window'
    _actor_reap rebuild "$finished" || die 'replacement did not exit within 150 seconds'
    cp -- "$run/actor-copy.out" "$run/rebuild.out" &&
        cp -- "$run/actor-copy.err" "$run/rebuild.err" || die 'cannot preserve replacement output'
    [[ $_actor_status == 0 && -s $run/rebuild.out ]] ||
        die "replacement failed with exit $_actor_status or empty output; see rebuild logs"
    now=$(_actor_clock) || die 'cannot read guest uptime'
    (( now <= finished )) || die 'replacement was reaped after its 150-second window'
    actors_prove
}
