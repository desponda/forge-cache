#!/bin/sh
# Sourced by run.sh after probe verify-seed and before the normal prepare.
# Run in the parent shell so the process helpers can reap their own children.

abort_drill_route() {
    launch "$1" 4096 /host/etcdctl --endpoints="$endpoints" \
        --dial-timeout=1s --command-timeout=3s --write-out=json get /forge/v1/config
    complete "$1" 5 4096
    # Compare the exact base64 value and its key revision from one linearizable
    # read. The store-wide header revision can advance while this key stays put.
    abort_record=$(awk '
        NR == 1 && /^\{/ && /"count":1}$/ {
            if (!match($0, /"mod_revision":[1-9][0-9]*/) ||
                substr($0, RSTART + RLENGTH, 1) !~ /[,}]/) exit 1
            revision = substr($0, RSTART + 15, RLENGTH - 15)
            sub(/"mod_revision":[1-9][0-9]*/, "")
            if (/"mod_revision":/) exit 1
            if (!match($0, /"value":"[A-Za-z0-9+\/=]+"/)) exit 1
            value = substr($0, RSTART + 9, RLENGTH - 10)
            sub(/"value":"[A-Za-z0-9+\/=]+"/, "")
            if (/"value":/) exit 1
            record = revision " " value
        }
        END {
            if (NR != 1 || !length(record)) exit 1
            print record
        }' "$out/$1.out") || fail "invalid catalog route evidence for $1"
    IFS=' ' read -r abort_route_revision abort_route_value <<EOF
$abort_record
EOF
}

abort_drill_config() {
    [ -f "$config" ] && [ ! -L "$config" ] &&
        cmp -s "$config" "$out/abort-original.conf" ||
        fail 'original quorum configuration changed during abort drill'
}

abort_drill_prepare() {
    launch "$1" 4096 /host/forge-service quorum-prepare "$config" 1 1 "$target_triple"
    complete "$1" 30 4096
    [ "$(line_count "$out/$1.out")" -eq 1 ] ||
        fail "wrong number of prepare acknowledgements for $1"
    abort_prepared_revision=$(awk '
        /^state=copying generation=1 weight=1 revision=[1-9][0-9]*$/ {
            print substr($4, 10)
            found = 1
        }
        END { if (NR != 1 || !found) exit 1 }' "$out/$1.out") ||
        fail "invalid prepare acknowledgement for $1"
    abort_drill_route "$1-route"
    [ "$abort_route_revision" = "$abort_prepared_revision" ] &&
        [ "$abort_route_value" != "$abort_active_value" ] ||
        fail "prepare acknowledgement does not match durable copying state for $1"
    abort_drill_config
    mark "abort_drill_prepared role=$1 generation=1 weight=1 revision=$abort_prepared_revision"
}

abort_drill_refusal() {
    launch "$1" 4096 /host/forge-service quorum-abort "$config" 1 1 "$2" "$3"
    collect "$1" 15 4096
    [ "$collected" -eq 1 ] && [ ! -s "$out/$1.out" ] && [ -s "$out/$1.err" ] ||
        fail "expected a clean abort refusal for $1 (status $collected)"
    abort_drill_route "$1-route"
    [ "$abort_route_revision" = "$abort_prepared_revision" ] &&
        [ "$abort_route_value" = "$abort_pending_value" ] ||
        fail "refused abort changed the prepared route for $1"
    abort_drill_config
    mark "abort_drill_refused role=$1 requested_revision=$3 prepared_revision=$abort_prepared_revision"
}

abort_drill_commit() {
    launch "$1" 4096 /host/forge-service quorum-abort "$config" 1 1 "$target_triple" \
        "$abort_prepared_revision"
    complete "$1" 30 4096
    abort_drill_route "$1-route"
    [ "$abort_route_revision" -gt "$abort_prepared_revision" ] &&
        [ "$abort_route_value" = "$abort_active_value" ] ||
        fail "abort did not durably restore generation one for $1"
    abort_drill_config
    mark "abort_drill_active role=$1 generation=1 revision=$abort_route_revision"
}

abort_drill_probe_ports() {
    grep -Eq "\"ports\":\\[$router_a,$router_b\\][,}]" "$1" ||
        fail "probe evidence does not name both expected routers in $1"
}

test_abort() {
    probe_receipt "$out/seed.jsonl" seed 0 160
    probe_receipt "$out/verify-seed.jsonl" verify 0 160
    abort_drill_probe_ports "$out/seed.jsonl"
    abort_drill_probe_ports "$out/verify-seed.jsonl"
    [ "${target_triple%%,*}" = 19104 ] || fail 'unexpected first destination owner port'
    [ -f "$config" ] && [ ! -L "$config" ] &&
        [ "$(wc -c <"$config")" -gt 0 ] && [ "$(wc -c <"$config")" -le 4096 ] ||
        fail 'expected a bounded original quorum configuration'
    cp "$config" "$out/abort-original.conf" || fail 'cannot preserve original quorum configuration'

    abort_drill_route abort-route-initial
    abort_active_value=$abort_route_value
    abort_initial_revision=$abort_route_revision
    abort_drill_prepare abort-prepare-first
    abort_first_revision=$abort_prepared_revision
    abort_first_value=$abort_route_value
    abort_pending_value=$abort_first_value
    [ "$abort_first_revision" -gt "$abort_initial_revision" ] ||
        fail 'first prepare did not advance the route revision'

    stop_server owner-4 KILL 137
    abort_drill_refusal abort-refuse-wrong-triple "$other_triple" "$abort_first_revision"
    abort_drill_refusal abort-refuse-old-active "$target_triple" "$abort_initial_revision"
    abort_drill_commit abort-first
    abort_first_active_revision=$abort_route_revision
    probe abort-verify-owner-down verify 0 160
    abort_drill_probe_ports "$out/abort-verify-owner-down.jsonl"

    # Preserve the first process's evidence before reusing its runner slot.
    mv "$out/owner-4.out" "$out/abort-owner-4-stopped.out" ||
        fail 'cannot retain stopped owner stdout'
    mv "$out/owner-4.err" "$out/abort-owner-4-stopped.err" ||
        fail 'cannot retain stopped owner stderr'
    launch owner-4 16384 env FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 \
        FORGE_MAX_BYTES=67108864 FORGE_MAX_OBJECTS=1024 FORGE_MAX_PARTS=4096 \
        /host/forge-service /data/owner-4 19104
    listener owner-4 19104
    mark 'abort_drill_owner_reopened role=owner-4 port=19104'

    abort_drill_prepare abort-prepare-second
    abort_pending_value=$abort_route_value
    [ "$abort_prepared_revision" -gt "$abort_first_active_revision" ] &&
        [ "$abort_pending_value" = "$abort_first_value" ] ||
        fail 'repeated prepare did not publish identical route bytes at a later revision'
    abort_drill_refusal abort-refuse-first-prepare "$target_triple" "$abort_first_revision"
    abort_drill_commit abort-second
    probe abort-verify-final verify 0 160
    abort_drill_probe_ports "$out/abort-verify-final.jsonl"
    abort_drill_config
    mark 'abort_drill_complete generation=1 verified=160 routers=2'
}
