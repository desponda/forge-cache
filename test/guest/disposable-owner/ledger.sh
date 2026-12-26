# Sourced by run.sh. Observations only, with named evidence under $run.
# The warmup and fresh target share the same 22-byte stdout/stderr blob.
# The fresh target writes exactly 16 MiB of zeroes followed by "fresh\n".
source "$checkout/test/guest/quorum-growth/debt.sh"

ledger_status_fields() {
    local line natural='(0|[1-9][0-9]{0,14})' positive='([1-9][0-9]{0,14})'
    local state=${3:-active} expected worker=null
    (( $(wc -c <"$1") <= 4096 && $(wc -l <"$1") == 1 )) || die "invalid status line count in $1"
    line=$(cat -- "$1")
    expected='^\{"aborts":0,"acks":2,"actions":'$positive',"destination":null,"generation":'$2
    expected+=',"groups":\[\[19101,19102,19103\]\],"objects":'$positive
    if [[ $state == rebuilding ]]; then
        expected+=',"rebuilding_slot":1'
        worker=$positive
    fi
    expected+=',"repairs":'$natural',"revision":'$positive',"state":"'$state'","weight":null,"worker_revision":'$worker'\}$'
    [[ $line =~ $expected ]] || die "unexpected $state generation-$2 status in $1"
    if [[ $state == rebuilding ]]; then
        (( BASH_REMATCH[5] > BASH_REMATCH[4] )) || die 'stale worker claim'
        printf '%s %s %s %s %s\n' "${BASH_REMATCH[4]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[1]}" \
            "${BASH_REMATCH[3]}" "${BASH_REMATCH[5]}"
        return
    fi
    printf '%s %s %s %s\n' "${BASH_REMATCH[4]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[1]}" "${BASH_REMATCH[3]}"
}

ledger_inventory_rows() {
    local file=$1 kind=$2 generation=$3 placement=$4 count=$5
    local report entries row rest pair
    local positive='([1-9][0-9]{0,14})' natural='(0|[1-9][0-9]{0,14})'
    local hash='([0-9a-f]{64})' meta pattern cut modified found=0
    local seen=' '
    (( $(wc -l <"$file") == 1 )) || die "invalid inventory line count in $file"
    report=$(cat -- "$file")
    meta='^\{"entries":\[(.*)\],"generation":'$generation',"kind":"'$kind'","next_cursor":null,"placement_revision":'$placement
    meta+=',"remaining":0,"revision":'$positive',"schema":"forge-quorum-inventory-v1"\}$'
    [[ $report =~ $meta ]] || die "incomplete or unfenced inventory in $file"
    entries=${BASH_REMATCH[1]}
    cut=${BASH_REMATCH[2]}
    ((cut >= placement)) || die "inventory cut predates placement in $file"
    printf '%s\n' "$cut" >"$file.cut"
    pattern='"mod_revision":"'$positive'","sha256":"'$hash'","size":"'$positive'"'
    if [[ $kind == actions ]]; then
        pattern='"charged_bytes":"'$positive'","closure_sha256":"'$hash'","dependency_bytes":"'$natural'","dependency_count":'$natural
        pattern+=',"mod_revision":"'$positive'","record_bytes":"'$positive'","result_bytes":"'$positive'"'
        pattern+=',"sha256":"'$hash'","size":"'$positive'"'
    fi
    pattern='^\{'$pattern'\}$'
    while [[ -n $entries ]]; do
        row=${entries%%\}*}}
        rest=${entries#*\}}
        [[ $row =~ $pattern ]] || die "invalid $kind row in $file"
        pair=$(ledger_field "$row" sha256):$(ledger_field "$row" size)
        [[ $seen != *" $pair "* ]] || die "duplicate $kind row in $file"
        seen+="$pair "
        modified=$(ledger_field "$row" mod_revision)
        ((modified <= cut)) || die "future $kind row in $file"
        printf '%s\n' "$row"
        found=$((found + 1))
        ((found <= 32)) || die "inventory row limit in $file"
        case $rest in
            '') break ;;
            ,\{*) entries=${rest#,} ;;
            *) die "invalid inventory row separator in $file" ;;
        esac
    done
    [[ $found == "$count" ]] || die "status and inventory row counts differ in $file"
}

ledger_field() {
    sed -nE "s/.*\"$2\":\"?([0-9a-f]+)\"?[,}].*/\1/p" <<<"$1"
}

ledger_receipt() {
    awk -v digest="$1" -v size="$3" '
        index($0, "\"sha256\":\"" digest "\"") && index($0, "\"size\":\"" size "\"") { print; found++ }
        END { exit !(found == 1) }
    ' "$2"
}

ledger_endpoints() {
    # CONFIG stores three little-endian voter ports immediately after
    # each 8-byte member ID. Read the preserved bootstrap, not host defaults.
    local offset bytes low high port endpoints='' seen=' '
    for offset in 48 58 68; do
        bytes=$(od -An -v -t u1 -j "$offset" -N 2 -- "$run/warmup.bootstrap") ||
            die 'could not read bootstrap voter ports'
        [[ $bytes =~ ^[[:space:]]*([0-9]{1,3})[[:space:]]+([0-9]{1,3})[[:space:]]*$ ]] ||
            die 'invalid bootstrap voter port'
        low=${BASH_REMATCH[1]} high=${BASH_REMATCH[2]}
        port=$((10#$low + (10#$high << 8)))
        ((port > 0 && port <= 65535)) && [[ $seen != *" $port "* ]] || die 'invalid or duplicate voter port'
        seen+="$port "
        endpoints+="${endpoints:+,}http://127.0.0.1:$port"
    done
    printf '%s\n' "$endpoints"
}

ledger_range() (
    local endpoints
    endpoints=$(ledger_endpoints) || die 'could not resolve bootstrap voter endpoints'
    ulimit -f 128
    timeout -k 1s 8s env -i PATH=/usr/bin:/bin LC_ALL=C "$ctl" \
        --endpoints="$endpoints" --dial-timeout=2s --command-timeout=5s --write-out=json get "$@"
)

ledger_inventories() {
    local phase=$1 generation=$2 placement=$3 objects=$4 actions=$5 kind wanted
    ((objects <= 32 && actions <= 32)) || die "oversized $phase inventory"
    for kind in receipts actions; do
        wanted=$actions
        if [[ $kind == receipts ]]; then wanted=$objects; fi
        quorum quorum-inventory "$kind" 32 - >"$run/$phase.$kind" || die "could not read $phase $kind"
        ledger_inventory_rows "$run/$phase.$kind" "$kind" "$generation" "$placement" "$wanted" |
            sort >"$run/$phase.$kind.rows" || die "invalid $phase $kind inventory"
    done
    cmp -s "$run/$phase.receipts.cut" "$run/$phase.actions.cut" || die "metadata moved across $phase inventories"
}

ledger_snapshot() {
    local phase=$1 generation=$2 values placement objects actions repairs cut row
    quorum quorum-status >"$run/$phase.status" || die "could not read $phase status"
    values=$(ledger_status_fields "$run/$phase.status" "$generation") || die "invalid $phase status"
    read -r placement objects actions repairs <<<"$values"
    ((repairs < 32)) || die "oversized $phase debt ledger"
    ledger_inventories "$phase" "$generation" "$placement" "$objects" "$actions"
    IFS= read -r cut <"$run/$phase.receipts.cut" || die "missing $phase revision"
    ledger_range /forge/v1/d --prefix --consistency=l --limit=32 --rev="$cut" >"$run/$phase.debt" &&
        debt_range_rows "$run/$phase.debt" 32 >"$run/$phase.debt.rows" || die "invalid $phase debt range"
    (( $(wc -l <"$run/$phase.debt.rows") == repairs + 2 )) &&
        awk -v cut="$cut" 'NR == 1 && $1 + 0 < cut + 0 {exit 1} NR > 1 && $4 + 0 > cut + 0 {exit 1}' "$run/$phase.debt.rows" ||
        die "incorrect $phase debt row count or cut"
    sed '1d' "$run/$phase.debt.rows" | sort >"$run/$phase.debt.actual"
    ledger_range /forge/v1/config --consistency=l --rev="$cut" >"$run/$phase.config" &&
        debt_range_rows "$run/$phase.config" 1 >"$run/$phase.config.rows" || die "invalid $phase CONFIG row"
    row=$(sed -n '2p' "$run/$phase.config.rows")
    [[ $row == 'L2ZvcmdlL3YxL2NvbmZpZw== '* && $(awk '{print $4}' <<<"$row") == "$placement" ]] ||
        die "$phase CONFIG does not match placement revision"
    printf '%s\n' "$row" >"$run/$phase.config.row"
}

ledger_zero_debt() {
    local phase=$1
    debt_expect_pair 2f666f7267652f76312f64656274 0000000000000000 "$run/ledger-seal" >"$run/$phase.debt.expected" &&
        awk '{print $1, $2}' "$run/$phase.debt.actual" | cmp -s - "$run/$phase.debt.expected" ||
        die "expected exact sealed zero debt in $phase"
}

# Bind the exact Bazel producer to the corresponding immutable catalog row.
# Files are the actual logs from this phase and its first clean cache hit.
ledger_match_action() {
    local seed=$1 hit=$2 rows=$3 hash size row key side
    (( $(wc -l <"$rows") == 1 )) || die "$seed expected one action row"
    row=$(cat "$rows")
    key="{\"sha256\":\"$(ledger_field "$row" sha256)\",\"size\":\"$(ledger_field "$row" size)\"}"
    hash=$(cut -d ' ' -f 1 "$run/$seed.hashes")
    case $seed in warmup) size=7 ;; published) size=16777222 ;; during) size=8 ;; *) die 'unknown seed' ;; esac
    timeout -k 1s 15s "${clean[@]}" "$forge" explain --output "$hash" "$size" \
        "$run/$seed.json" "$run/$hit.json" >"$run/$seed.producer" || die "$seed producer unavailable"
    for side in before after; do
        grep -Fq "\"${side}_action\":$key" "$run/$seed.producer" ||
            die "$seed $side action did not match the catalog"
    done
}

ledger_warm() (
    local log=f4efd9e388a12b73f9d16beb93e2bf40cb27d77f4371ee93775009961f90072f
    local artifact=d311f2e9cf93e8a39968d5cff44cc2ddb7b8f71a673e3286e7e943cca1fb8206
    mkdir -- "$run/ledger-seal" || die 'could not allocate ledger scratch'
    [[ -f $config && ! -L $config ]] || die 'missing original bootstrap'
    head -c 4097 -- "$config" >"$run/warmup.bootstrap" || die 'could not record bootstrap'
    local bootstrap_size
    bootstrap_size=$(wc -c <"$run/warmup.bootstrap")
    ((bootstrap_size >= 205 && bootstrap_size <= 4096)) &&
        head -c 24 -- "$run/warmup.bootstrap" | cmp -s - <(printf 'forge-catalog-config-2L\0') || die 'invalid large bootstrap shape'
    ledger_snapshot warmup 1
    ledger_zero_debt warmup
    ledger_match_action warmup warm-hit "$run/warmup.actions.rows"
    ledger_receipt "$log" "$run/warmup.receipts.rows" 22 >/dev/null || die 'missing prewarmed shared log'
    if grep -Fq "\"sha256\":\"$artifact\"" "$run/warmup.receipts.rows"; then die 'fresh output was already published'; fi
)

ledger_published() {
    local artifact=d311f2e9cf93e8a39968d5cff44cc2ddb7b8f71a673e3286e7e943cca1fb8206
    local log=f4efd9e388a12b73f9d16beb93e2bf40cb27d77f4371ee93775009961f90072f
    local closure=cf3e82cb72df3217d1b8f334cb6c675b43c067b1d89380bacb14f601b4e8a833
    local kind action action_hash action_size action_revision artifact_row artifact_revision log_row log_revision
    local row digest size pair fingerprint tickets=0 auxiliaries=0 action_blob=0 expected_count
    local key_prefix=2f666f7267652f76312f642f debt_key=2f666f7267652f76312f64656274
    local akey lkey b64
    for kind in receipts actions; do
        comm -23 "$run/warmup.$kind.rows" "$run/published.$kind.rows" >"$run/published.removed.$kind"
        [[ ! -s $run/published.removed.$kind ]] || die "warm $kind changed during publication"
        comm -13 "$run/warmup.$kind.rows" "$run/published.$kind.rows" >"$run/published.new.$kind"
    done
    (( $(wc -l <"$run/published.new.actions") == 1 )) || die 'expected one new action'
    action=$(cat "$run/published.new.actions")
    action_hash=$(ledger_field "$action" sha256)
    action_size=$(ledger_field "$action" size)
    action_revision=$(ledger_field "$action" mod_revision)
    [[ $(ledger_field "$action" dependency_count) == 2 &&
        $(ledger_field "$action" dependency_bytes) == 16777244 &&
        $(ledger_field "$action" closure_sha256) == "$closure" ]] || die 'fresh action closure differs'
    artifact_row=$(ledger_receipt "$artifact" "$run/published.new.receipts" 16777222) || die 'missing fresh artifact receipt'
    artifact_revision=$(ledger_field "$artifact_row" mod_revision)
    ((artifact_revision < action_revision)) || die 'artifact receipt did not precede its action'
    log_row=$(ledger_receipt "$log" "$run/warmup.receipts.rows" 22) || die 'missing warm log receipt'
    log_revision=$(ledger_field "$log_row" mod_revision)

    fingerprint=$(sha256sum -- "$run/warmup.bootstrap") || die 'could not hash bootstrap'
    fingerprint=${fingerprint%% *}
    : >"$run/published.debt.expected"
    : >"$run/published.ticket-births"
    while IFS= read -r row; do
        digest=$(ledger_field "$row" sha256)
        size=$(ledger_field "$row" size)
        if [[ $digest != "$artifact" ]]; then
            ((size <= 4096)) || die 'unexpected fresh auxiliary blob size'
            auxiliaries=$((auxiliaries + 1))
            if [[ $digest == "$action_hash" && $size == "$action_size" ]]; then action_blob=1; fi
        fi
        printf -v pair '%s%016x' "$digest" "$size"
        debt_expect_pair "$key_prefix$pair" "$fingerprint" "$run/ledger-seal" >>"$run/published.debt.expected" ||
            die 'could not seal fresh ticket'
        b64=$(debt_bytes "$key_prefix$pair" | base64 | tr -d '\n') || die 'could not encode fresh ticket key'
        printf '%s %s\n' "$b64" "$(ledger_field "$row" mod_revision)" >>"$run/published.ticket-births"
        tickets=$((tickets + 1))
    done <"$run/published.new.receipts"
    ((auxiliaries <= 2 && (auxiliaries == 0 || action_blob == 1))) || die 'unexpected Bazel auxiliary receipts'
    printf -v pair '%s%016x' "$log" 22
    debt_expect_pair "$key_prefix$pair" "$fingerprint" "$run/ledger-seal" >>"$run/published.debt.expected" || die 'could not seal log ticket'
    lkey=$(debt_bytes "$key_prefix$pair" | base64 | tr -d '\n')
    printf -v pair '%s%016x' "$artifact" 16777222
    akey=$(debt_bytes "$key_prefix$pair" | base64 | tr -d '\n')
    tickets=$((tickets + 1))
    printf -v expected_count '%016x' "$tickets"
    debt_expect_pair "$debt_key" "$expected_count" "$run/ledger-seal" >>"$run/published.debt.expected" || die 'could not seal debt count'
    awk '{print $1, $2}' "$run/published.debt.actual" | cmp -s - <(sort "$run/published.debt.expected") ||
        die 'published ticket keys, seals or count differ'
    awk '
        NR == FNR { birth[$1] = $2; next }
        $1 in birth { if ($3 + 0 != birth[$1] + 0) exit 1; delete birth[$1] }
        END { for (key in birth) exit 1 }
    ' "$run/published.ticket-births" "$run/published.debt.actual" || die 'fresh tickets and receipts have different creation revisions'
    awk -v artifact_key="$akey" -v log_key="$lkey" -v birth="$artifact_revision" -v old="$log_revision" -v action_rev="$action_revision" '
        $1 == artifact_key && $3 + 0 == birth + 0 && $4 + 0 > birth + 0 && $4 + 0 < action_rev + 0 && $5 + 0 >= 2 { refreshed++; a = $4 }
        $1 == log_key && $3 + 0 > old + 0 && $4 + 0 < action_rev + 0 { renewed++; l = $4 }
        END { exit !(refreshed == 1 && renewed == 1 && a == l) }
    ' "$run/published.debt.actual" || die 'artifact or log ticket does not bind the degraded action publication'
}

ledger_outage() (
    local phase=$1 kind
    case $phase in published|unavailable) ;; *) die "invalid outage ledger phase $phase" ;; esac
    cmp -s "$config" "$run/warmup.bootstrap" || die 'bootstrap changed during outage'
    ledger_snapshot "$phase" 1
    cmp -s "$run/$phase.config.row" "$run/warmup.config.row" || die 'placement changed during outage'
    if [[ $phase == published ]]; then
        ledger_published
    else
        ledger_match_action published outage-hit "$run/published.new.actions"
        for kind in receipts.rows actions.rows debt.actual status; do
            cmp -s "$run/$phase.$kind" "$run/published.$kind" || die "outage hit changed $kind"
        done
    fi
)

ledger_during() (
    local artifact=74b046e31108564c7de6d058c16cedcef941bfc0635a0f1655ec369725e2461a
    local log=edbf6d853be1ec60a828426e4bb146822ad5247d820538b0125abb1c66ebcee1
    local closure=823cf66cb47e0d5230af972cfb2ec56d90aabe88bc67128cea1c5ab71711d61d
    local values placement objects actions worker active kind action action_hash action_size action_revision
    local artifact_row log_row artifact_revision log_revision row digest size auxiliaries=0 action_blob=0
    cmp -s "$config" "$run/warmup.bootstrap" || die 'bootstrap changed during rebuild'
    values=$(ledger_status_fields "$run/during-end.status" 2 rebuilding) || die 'invalid rebuild end status'
    read -r placement objects actions _ worker <<<"$values"
    # Compare the immutable rows after cutover. Sampling them live would
    # race the separate ticket workers and the final placement transition.
    values=$(ledger_status_fields "$run/recovered.status" 2)
    read -r active _ <<<"$values"
    [[ $objects == "$(wc -l <"$run/recovered.receipts.rows")" &&
        $actions == "$(wc -l <"$run/recovered.actions.rows")" ]] ||
        die 'inventory counts changed between the overlap build and activation'

    for kind in receipts actions; do
        comm -23 "$run/published.$kind.rows" "$run/recovered.$kind.rows" >"$run/during.removed.$kind"
        [[ ! -s $run/during.removed.$kind ]] || die "published $kind changed during rebuild"
        comm -13 "$run/published.$kind.rows" "$run/recovered.$kind.rows" >"$run/during.new.$kind"
    done
    (( $(wc -l <"$run/during.new.actions") == 1 )) || die 'expected one new action during rebuild'
    ledger_match_action during during-hit "$run/during.new.actions"
    action=$(cat "$run/during.new.actions")
    action_hash=$(ledger_field "$action" sha256)
    action_size=$(ledger_field "$action" size)
    action_revision=$(ledger_field "$action" mod_revision)
    [[ $(ledger_field "$action" dependency_count) == 2 &&
        $(ledger_field "$action" dependency_bytes) == 29 &&
        $(ledger_field "$action" closure_sha256) == "$closure" ]] || die 'action closure differs during rebuild'
    artifact_row=$(ledger_receipt "$artifact" "$run/during.new.receipts" 8) || die 'missing overlap artifact receipt'
    log_row=$(ledger_receipt "$log" "$run/during.new.receipts" 21) || die 'missing overlap log receipt'
    artifact_revision=$(ledger_field "$artifact_row" mod_revision)
    log_revision=$(ledger_field "$log_row" mod_revision)
    ((placement < worker && worker < artifact_revision && artifact_revision < action_revision &&
        worker < log_revision && log_revision < action_revision && action_revision < active)) ||
        die 'overlap receipts must precede their action in the rebuild placement'

    while IFS= read -r row; do
        digest=$(ledger_field "$row" sha256)
        size=$(ledger_field "$row" size)
        case "$digest:$size" in "$artifact:8"|"$log:21") continue ;; esac
        ((size <= 4096)) || die 'unexpected rebuild auxiliary blob size'
        auxiliaries=$((auxiliaries + 1))
        if [[ $digest == "$action_hash" && $size == "$action_size" ]]; then action_blob=1; fi
    done <"$run/during.new.receipts"
    ((auxiliaries <= 2 && (auxiliaries == 0 || action_blob == 1))) || die 'unexpected rebuild auxiliary receipts'
)

ledger_recovered() (
    local phase=$1 kind
    case $phase in recovered|cold) ;; *) die "invalid recovery ledger phase $phase" ;; esac
    cmp -s "$config" "$run/warmup.bootstrap" || die 'bootstrap changed during recovery'
    ledger_snapshot "$phase" 2
    ledger_zero_debt "$phase"
    if [[ $phase == recovered ]]; then
        ledger_during
    else
        for kind in receipts actions; do
            cmp -s "$run/cold.$kind.rows" "$run/recovered.$kind.rows" || die "cold reopen changed $kind rows"
        done
        cmp -s "$run/cold.status" "$run/recovered.status" &&
            cmp -s "$run/cold.config.row" "$run/recovered.config.row" &&
            cmp -s "$run/cold.debt.actual" "$run/recovered.debt.actual" || die 'cold restart changed the recovered ledger'
    fi
)
