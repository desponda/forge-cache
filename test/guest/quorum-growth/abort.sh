#!/bin/sh
# Sourced by run.sh after probe verify-seed and before the normal prepare.
# Run in the parent shell so the process helpers can reap their own children.

abort_drill_route() {
    # Read the value and key revision from the same linearizable snapshot.
    snapshot_config "$1"
    IFS= read -r abort_route_revision <"$out/$1.revision" ||
        fail "cannot read durable route revision for $1"
}

abort_drill_config() {
    [ -f "$config" ] && [ ! -L "$config" ] &&
        cmp -s "$config" "$out/abort-original.conf" ||
        fail 'original quorum configuration changed during abort drill'
}

abort_drill_distinct() {
    abort_new_route=$1
    shift
    for abort_old_route do
        if cmp -s "$out/$abort_new_route.bin" "$out/$abort_old_route.bin"; then
            fail "reused catalog route bytes at $abort_new_route and $abort_old_route"
        else
            [ "$?" -eq 1 ] || fail "cannot compare route bytes at $abort_new_route and $abort_old_route"
        fi
    done
}

abort_drill_status() {
    launch "$1" 4096 /host/forge-service quorum-status "$config"
    complete "$1" 15 4096
    [ "$(line_count "$out/$1.out")" -eq 1 ] ||
        fail "wrong number of quorum status rows for $1"
    # Match each field exactly once in the compact JSON status. The field
    # order is immaterial, including the nested array of current groups.
    awk -v state="$2" -v aborts="$3" -v revision="$abort_route_revision" \
        -v source="$source_triple" -v target="$target_triple" '
        BEGIN {
            expected["aborts"] = aborts
            expected["acks"] = "3"
            expected["actions"] = "160"
            expected["destination"] = (state == "copying" ? "[" target "]" : "null")
            expected["generation"] = "1"
            expected["groups"] = "[[" source "]]"
            expected["objects"] = "160"
            expected["repairs"] = "0"
            expected["revision"] = revision
            expected["state"] = "\"" state "\""
            expected["weight"] = (state == "copying" ? "1" : "null")
            expected["worker_revision"] = "null"
        }
        NR == 1 && /^\{.*\}$/ {
            row = substr($0, 2, length($0) - 2)
            while (length(row)) {
                if (!match(row, /^"[a-z_]+":/)) exit 1
                key = substr(row, 2, RLENGTH - 3)
                row = substr(row, RLENGTH + 1)
                if (!(key in expected) || index(row, expected[key]) != 1) exit 1
                row = substr(row, length(expected[key]) + 1)
                delete expected[key]
                if (length(row)) {
                    if (substr(row, 1, 1) != "," || length(row) == 1) exit 1
                    row = substr(row, 2)
                }
            }
            valid = 1
        }
        END {
            if (NR != 1 || !valid) exit 1
            for (key in expected) exit 1
        }' "$out/$1.out" ||
        fail "unexpected $2 status for $1 at revision $abort_route_revision"
    abort_drill_config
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
    [ "$abort_route_revision" = "$abort_prepared_revision" ] ||
        fail "prepare acknowledgement does not match durable copying state for $1"
    abort_pending_route=$1-route
    abort_drill_status "$1-status" copying "$2"
    mark "abort_drill_prepared role=$1 generation=1 weight=1 revision=$abort_prepared_revision"
}

abort_drill_refusal() {
    launch "$1" 4096 /host/forge-service quorum-abort "$config" 1 1 "$2" "$3"
    collect "$1" 15 4096
    [ "$collected" -eq 1 ] && [ ! -s "$out/$1.out" ] &&
        grep -Fq 'abort does not match the prepared placement revision' "$out/$1.err" ||
        fail "expected a clean abort refusal for $1 (status $collected)"
    abort_drill_route "$1-route"
    [ "$abort_route_revision" = "$abort_prepared_revision" ] &&
        cmp -s "$out/$1-route.bin" "$out/$abort_pending_route.bin" ||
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
        [ "$(line_count "$out/$1.out")" -eq 1 ] &&
        grep -Fxq "state=active generation=1 revision=$abort_route_revision aborted=$abort_prepared_revision" "$out/$1.out" ||
        fail "abort acknowledgement does not match durable active state for $1"
    abort_drill_status "$1-status" active "$2"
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
    cmp -s "$out/abort-route-initial.bin" "$out/abort-original.conf" ||
        fail 'initial catalog route differs from the original configuration'
    abort_initial_revision=$abort_route_revision
    abort_drill_status abort-initial-status active 0

    abort_drill_prepare abort-prepare-first 0
    abort_first_revision=$abort_prepared_revision
    [ "$abort_first_revision" -gt "$abort_initial_revision" ] ||
        fail 'first prepare did not advance the route revision'
    abort_drill_distinct abort-prepare-first-route abort-route-initial

    stop_server owner-4 KILL 137
    abort_drill_status abort-copying-owner-down copying 0
    abort_drill_refusal abort-refuse-wrong-triple "$other_triple" "$abort_first_revision"
    abort_drill_refusal abort-refuse-old-active "$target_triple" "$abort_initial_revision"
    abort_drill_commit abort-first 1
    abort_drill_distinct abort-first-route abort-route-initial abort-prepare-first-route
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

    abort_drill_prepare abort-prepare-second 1
    [ "$abort_prepared_revision" -gt "$abort_first_active_revision" ] ||
        fail 'second prepare did not advance the route revision'
    abort_drill_distinct abort-prepare-second-route abort-route-initial abort-prepare-first-route abort-first-route
    abort_drill_refusal abort-refuse-first-prepare "$target_triple" "$abort_first_revision"
    abort_drill_commit abort-second 2
    abort_drill_distinct abort-second-route abort-route-initial abort-prepare-first-route abort-first-route abort-prepare-second-route
    probe abort-verify-final verify 0 160
    abort_drill_probe_ports "$out/abort-verify-final.jsonl"
    abort_drill_config
    mark 'abort_drill_complete generation=1 verified=160 routers=2'
}
