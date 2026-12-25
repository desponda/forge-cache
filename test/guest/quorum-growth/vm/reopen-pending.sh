#!/bin/sh
# Source from reopen.sh after its lifecycle helpers and before its default
# verification. Call reopen_pending guest-batch-first|guest-stream-first,
# then exit the enclosing reopen.sh successfully. Its cleanup trap owns both
# router children and scratch. The launcher owns all owner and voter guests.
# Stage debt.sh alongside the ordinary reopen and pending-loss tools.

pending_file() {
    [ -f "$1" ] && [ ! -L "$1" ] && [ -s "$1" ] &&
        [ "$(wc -c <"$1")" -le "$2" ] || fail "invalid retained evidence ${1##*/}"
}

pending_status() {
    local_stage=$1
    capture "$local_stage" 15 env FORGE_MIRROR_ACKS=2 \
        /host/forge-service guest-quorum-status "$config" ||
        fail 'pending-loss cold catalog status failed'
    cmp -s "$scratch/$local_stage.out" "$saved/loss-final.out" ||
        fail 'cold catalog status differs from the fresh committed retry'
}

pending_placements() {
    # Match the base envelope and the committed one-append envelope with
    # one abort. The six pins must be unique and retain bootstrap order.
    {
        od -An -v -tx1 "$config" | tr -d ' \n'
        printf '\n'
        od -An -v -tx1 "$saved/route-committed.bin" | tr -d ' \n'
        printf '\n'
    } | awk -v hash="$config_before" -v scratch="$scratch" '
        function at(n, len) {return substr($0,2*n+1,2*len)}
        NR == 1 {
            if (length($0) != 410 || at(0,24) != "666f7267652d636174616c6f672d636f6e6669672d326100" ||
                at(32,8) != "0100000000000000" || at(70,1) != "01")
                exit 1
            for (i=0;i<3;i++) {
                if (at(71+34*i,2) != sprintf("%02x4a",157+i)) exit 1
                old[i]=at(73+34*i,32)
                printf "\"%s\"%s", old[i], (i == 2 ? "\n" : ",") > (scratch "/bootstrap.pins")
            }
            print at(173,32) > (scratch "/bootstrap.pins")
        }
        NR == 2 {
            if (length($0) != 716 || at(0,24) != "666f7267652d636174616c6f672d726f757465732d763100" ||
                at(24,32) != hash || at(56,4) != "02010000" || at(60,8) != "0100000000000000" ||
                at(68,17) != "666f7267652d6d656d626572732d763200" ||
                at(85,8) != "0200000000000000" || at(93,1) != "01" ||
                at(94,8) != "a04aa14aa24a0100") exit 1
            for (i=0;i<6;i++) {
                pin=at(102+i*32,32)
                if (pin !~ /^[0-9a-f]+$/ || pin !~ /[1-9a-f]/ || seen[pin]++ ||
                    (i<3 && old[i] != pin)) exit 1
                printf "\"%s\"%s", pin, (i % 3 == 2 ? "\n" : ",") > (scratch "/committed.pins")
            }
            print at(326,32) > (scratch "/committed.pins")
            good=1
        }
        END {exit !(NR == 2 && good)}' || fail 'invalid pending-loss bootstrap or committed route envelope'
    base_seal=$(head -c 173 "$config" | sha256sum)
    route_seal=$(head -c 326 "$saved/route-committed.bin" | sha256sum)
    [ "${base_seal%% *}" = "$(tail -n 1 "$scratch/bootstrap.pins")" ] &&
        [ "${route_seal%% *}" = "$(tail -n 1 "$scratch/committed.pins")" ] &&
        cmp -s "$scratch/bootstrap.pins" "$saved/bootstrap.pins" &&
        cmp -s "$scratch/committed.pins" "$saved/route-committed.pins" ||
        fail 'retained seals or ordered pins disagree with CONFIG bytes'
    route_hash=$(sha256sum "$saved/route-committed.bin") || fail 'cannot hash committed CONFIG'
    committed_hash=${route_hash%% *}
}

pending_config() {
    capture pending-config 8 /host/etcdctl --endpoints=http://198.51.100.2:19201 \
        --dial-timeout=1s --command-timeout=4s --write-out=json \
        get /forge/v1/config --consistency=l --limit=2 ||
        fail 'cannot read linearizable cold CONFIG'
    debt_range_rows "$scratch/pending-config.out" 1 >"$scratch/config.rows" ||
        fail 'invalid cold CONFIG range'
    set -- $(sed -n '2p' "$scratch/config.rows")
    [ "$#" -eq 5 ] && [ "$1" = 'L2ZvcmdlL3YxL2NvbmZpZw==' ] &&
        [ "$4" = "$committed_revision" ] && [ "$5" = 5 ] ||
        fail 'cold CONFIG key or revision differs from the committed retry'
    printf '%s' "$2" | base64 -d >"$scratch/cold-route.bin" ||
        fail 'cannot decode cold CONFIG'
    cmp -s "$scratch/cold-route.bin" "$saved/route-committed.bin" ||
        fail 'cold CONFIG bytes differ from the committed retry'
}

pending_debt() {
    mkdir "$scratch/debt"
    # This prefix includes the sealed count key and every ticket. A limit of
    # two makes any extra row, including an orphan ticket, fail the check.
    debt_expect_pair 2f666f7267652f76312f64656274 0000000000000000 "$scratch/debt" \
        >"$scratch/debt/expected" || fail 'cannot reconstruct sealed zero debt count'
    capture pending-debt 8 /host/etcdctl --endpoints=http://198.51.100.2:19201 \
        --dial-timeout=1s --command-timeout=4s --write-out=json \
        get /forge/v1/d --prefix --consistency=l --limit=2 ||
        fail 'cannot read cold catalog debt range'
    debt_range_rows "$scratch/pending-debt.out" 1 >"$scratch/debt/rows" ||
        fail 'expected a cold catalog debt count without tickets'
    awk 'NR == 2 {print $1, $2}' "$scratch/debt/rows" >"$scratch/debt/actual"
    cmp -s "$scratch/debt/expected" "$scratch/debt/actual" ||
        fail 'cold catalog debt count did not match the sealed zero'
}

pending_receipt() {
    [ "$(wc -c <"$1")" -le 4096 ] && [ "$(wc -l <"$1")" -eq 1 ] &&
        one_json "$1" || fail "invalid ${1##*/} receipt"
    if [ "${3:-}" = timed ]; then
        elapsed=$(sed -n 's/^.*"elapsed_us":\([1-9][0-9]\{0,7\}\),.*$/\1/p' "$1")
        [ -n "$elapsed" ] && [ "$elapsed" -le 90000000 ] ||
            fail "invalid duration in ${1##*/}"
        actual=$(sed "s/\"elapsed_us\":$elapsed,/\"elapsed_us\":0,/" "$1")
    else
        actual=$(cat "$1")
    fi
    [ "$actual" = "$2" ] || fail "unexpected ${1##*/} receipt"
}

reopen_pending() {
    [ "$#" -eq 1 ] || fail 'expected one pending-loss order'
    case "$1" in
        guest-batch-first) protocol=batch ;;
        guest-stream-first) protocol=stream ;;
        *) fail 'invalid cold pending-loss order' ;;
    esac
    order=$1
    [ -f /host/settings ] && [ ! -L /host/settings ] &&
        [ "$(wc -c </host/settings)" -eq 7 ] &&
        [ "$(cat /host/settings)" = reopen ] || fail 'expected the cold guest phase'
    [ ! -e /host/outage-mode ] && [ ! -L /host/outage-mode ] ||
        fail 'pending-loss reopen cannot use the combined-outage profile'
    ack_env=FORGE_MIRROR_ACKS=2
    saved=/data/evidence
    [ -d "$saved" ] && [ ! -L "$saved" ] || fail 'missing fresh control evidence'
    for name in loss-before.out loss-final.out bootstrap.pins route-committed.pins route-committed.bin; do
        pending_file "$saved/$name" 4096
    done
    pending_file "$saved/route-committed.revision" 16
    IFS= read -r committed_revision <"$saved/route-committed.revision" ||
        fail 'missing committed revision'
    case "$committed_revision" in ''|0*|*[!0-9]*) fail 'invalid committed revision';; esac
    [ "$(wc -c <"$saved/route-committed.revision")" -eq "$((${#committed_revision} + 1))" ] ||
        fail 'expected one committed revision line'
    pending_revision=$(sed -n 's/^.*"revision":\([1-9][0-9]*\),.*$/\1/p' "$saved/loss-before.out")
    case "$pending_revision" in ''|0*|*[!0-9]*) fail 'invalid captured pending revision';; esac
    [ "${#pending_revision}" -le 15 ] && [ "$pending_revision" -lt "$committed_revision" ] ||
        fail 'pending revision must precede the committed retry'
    pending_placements

    [ -f /host/debt.sh ] && [ ! -L /host/debt.sh ] || fail 'missing catalog range helpers'
    . /host/debt.sh
    for slot in 1 2 3; do
        endpoint=http://198.51.100.$((slot + 1)):$((19200 + slot))
        capture "pending-voter-$slot" 8 /host/etcdctl --endpoints="$endpoint" \
            --dial-timeout=1s --command-timeout=4s endpoint health ||
            fail "cold voter $slot is unhealthy"
    done
    pending_status pending-status-before
    pending_config
    start_router "$a"
    start_router "$b"

    capture pending-routed 95 /host/quorum-growth-probe pending-loss final "$order" "$a" "$b" \
        "$saved/loss-before.out" "$scratch/pending-status-before.out" ||
        fail 'pending-loss cold ByteStream reads or upload status failed'
    pending_receipt "$scratch/pending-routed.out" \
        "{\"committed_revision\":$committed_revision,\"count\":7,\"event\":\"summary\",\"first\":255,\"first_protocol\":\"$protocol\",\"mode\":\"pending-loss\",\"passed\":true,\"pending_revision\":$pending_revision,\"phase\":\"final\",\"router_ports\":[$a,$b],\"schema\":\"forge-quorum-growth-probe-v1\",\"verified_bytes\":1835008,\"verified_routes\":14,\"verified_write_statuses\":14}"
    routers_alive

    # The loss fixture publishes only the seed action, which both routers
    # must recover independently with its exact CAS dependency.
    capture pending-action 90 /host/quorum-growth-probe verify "$a" "$b" 255 1 ||
        fail 'pending-loss cold action verification failed'
    pending_receipt "$scratch/pending-action.out" \
        "{\"count\":1,\"elapsed_us\":0,\"event\":\"summary\",\"first\":255,\"mode\":\"verify\",\"passed\":true,\"ports\":[$a,$b],\"schema\":\"forge-quorum-growth-probe-v1\",\"verified_bytes\":262144,\"verified_items\":1,\"verified_routes\":2}" timed
    routers_alive

    capture pending-direct 90 /host/quorum-growth-probe guest-direct 1 255 7 ||
        fail 'pending-loss cold direct owner audit failed'
    old_pins=$(head -n 1 "$scratch/committed.pins")
    new_pins=$(sed -n '2p' "$scratch/committed.pins")
    pending_receipt "$scratch/pending-direct.out" \
        "{\"count\":7,\"elapsed_us\":0,\"event\":\"summary\",\"first\":255,\"last\":261,\"mode\":\"guest-direct\",\"moved_items\":7,\"new_owner_ids\":[$new_pins],\"new_ports\":[19104,19105,19106],\"old_owner_ids\":[$old_pins],\"old_ports\":[19101,19102,19103],\"passed\":true,\"schema\":\"forge-quorum-growth-probe-v1\",\"verified_bytes\":2752512,\"verified_copies\":21,\"verified_items\":7,\"weight\":1}" timed

    pending_debt
    pending_status pending-status-after
    pending_config
    [ "$(fingerprint)" = "$config_before" ] || fail 'bootstrap changed during the cold audit'
    routers_alive
    kill -TERM "$pa" && kill -TERM "$pb" || fail 'cannot request cold router shutdown'
    cold_polls=0
    while live "$pa" "$ba" || live "$pb" "$bb"; do
        [ "$cold_polls" -lt 320 ] || fail 'cold router shutdown deadline'
        cold_polls=$((cold_polls + 1))
        sleep .1
    done
    collect "$pa" "$ba" 0 || fail "cannot collect cold router $a"
    pa=
    [ "$status" -eq 0 ] || fail "cold router $a exited $status after SIGTERM"
    collect "$pb" "$bb" 0 || fail "cannot collect cold router $b"
    pb=
    [ "$status" -eq 0 ] || fail "cold router $b exited $status after SIGTERM"

    cat "$scratch/pending-status-before.out" "$scratch/pending-routed.out" \
        "$scratch/pending-action.out" "$scratch/pending-direct.out" ||
        fail 'cannot emit cold pending-loss receipts'
    printf 'QUORUM_GROWTH_PENDING_REOPEN_COMPLETE boot=%s order=%s config_sha256=%s route_sha256=%s pending_revision=%s catalog_revision=%s verified=7 routes=14 statuses=14 copies=21 moved=7 action_routes=2 debts=0 voters=3\n' \
        "$boot" "$order" "$config_before" "$committed_hash" "$pending_revision" "$committed_revision"
}
