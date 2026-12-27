#!/bin/sh
# Sourced by run.sh after the shared map arrives. Only edge guests run fleet CLI.

fleet_zero=0000000000000000000000000000000000000000000000000000000000000000

fleet_line() (
    [ -f "$1" ] && [ ! -L "$1" ] || fail "expected regular fleet file $1"
    bytes=$(wc -c <"$1")
    [ "$bytes" -gt 1 ] && [ "$bytes" -le "$2" ] || fail "invalid fleet file size $1"
    IFS= read -r value <"$1" || fail "missing fleet line terminator $1"
    [ "$bytes" -eq "$((${#value} + 1))" ] || fail "extra or invalid data in $1"
    printf '%s\n' "$value"
)

fleet_id() (
    value=$(fleet_line "$1" 65) || exit 1
    printf '%s\n' "$value" | grep -Eq '^[0-9a-f]{64}$' &&
        [ "$value" != "$fleet_zero" ] ||
        fail "invalid fleet identity $1"
    printf '%s\n' "$value"
)

fleet_candidate() {
    wait_marker candidate data
    candidate=$(fleet_line /host/candidate 71) || fail 'invalid candidate file'
    printf '%s\n' "$candidate" | grep -Eq '^19103=[0-9a-f]{64}$' || fail 'invalid candidate member'
    fleet_seen=
    for fleet_member in "${cas_members%%,*}" "${cas_members#*,}" \
        "${action_members%%,*}" "${action_members#*,}" "$candidate"; do
        fleet_pin=${fleet_member#*=}
        [ "$fleet_pin" != "$fleet_zero" ] || fail 'zero fleet member pin'
        case " $fleet_seen " in *" $fleet_pin "*) fail 'duplicate fleet member pin' ;; esac
        fleet_seen="$fleet_seen $fleet_pin"
    done
}

fleet_cli() {
    fleet_log=fleet-$1
    fleet_verb=$2
    shift 2
    fleet_remaining=$((boot_deadline - $(seconds)))
    [ "$fleet_remaining" -gt 0 ] || fail "deadline before fleet $fleet_verb"
    if [ "$fleet_remaining" -gt 15 ]; then fleet_remaining=15; fi
    alive
    (ulimit -f 16 || exit 1; exec timeout -k 1 "$fleet_remaining" env -i PATH="$PATH" LC_ALL=C TMPDIR=/run \
        "$forge" "disposable-live-$fleet_verb" "$layout" "$fleet_root" "$@") \
        >"$out/$fleet_log.out" 2>"$out/$fleet_log.err"
}

fleet_setup_edge() {
    fleet_root=/data/live
    fleet_root_file=/data/fleet-root.id
    fleet_sha_file=/data/fleet-binding.id
    if [ "$phase" = fresh ]; then
        for fleet_file in "$fleet_root" "$fleet_root_file" "$fleet_sha_file"; do
            [ ! -e "$fleet_file" ] && [ ! -L "$fleet_file" ] || fail "fresh fleet disk has $fleet_file"
        done
        fleet_cli init init --fleet 2 || fail 'fleet init failed'
        fleet_root_id=$(fleet_id "$out/fleet-init.out") || fail 'invalid fleet init receipt'
        printf '%s\n' "$fleet_root_id" >"$fleet_root_file"
    else
        [ -d "$fleet_root" ] && [ ! -L "$fleet_root" ] || fail 'missing persisted growth root'
        fleet_root_id=$(fleet_id "$fleet_root_file") || fail 'missing persisted root identity'
    fi
    emit ROOT " id=$fleet_root_id"
    wait_marker roots data
    fleet_ids=$(fleet_line /host/roots 130) || fail 'invalid roots file'
    printf '%s\n' "$fleet_ids" | grep -Eq '^[0-9a-f]{64},[0-9a-f]{64}$' || fail 'invalid root roster'
    fleet_a=${fleet_ids%%,*} fleet_b=${fleet_ids#*,}
    [ "$fleet_a" != "$fleet_b" ] && [ "$fleet_a" != "$fleet_zero" ] && [ "$fleet_b" != "$fleet_zero" ] ||
        fail 'zero or duplicate root ID'
    case "$slot" in
        1) [ "$fleet_root_id" = "$fleet_a" ] || fail 'wrong slot 1 root ID' ;;
        2) [ "$fleet_root_id" = "$fleet_b" ] || fail 'wrong slot 2 root ID' ;;
    esac
    if [ "$phase" = fresh ]; then
        fleet_cli bind bind "$fleet_ids" || fail 'fleet bind failed'
        fleet_sha=$(fleet_id "$out/fleet-bind.out") || fail 'invalid fleet bind receipt'
        printf '%s\n' "$fleet_sha" >"$fleet_sha_file"
        timeout -k 1 8 sync || fail 'persisted fleet receipts did not sync'
    else
        fleet_sha=$(fleet_id "$fleet_sha_file") || fail 'missing persisted fleet binding'
    fi
    emit BOUND " fleet=$fleet_sha"
}

fleet_report() {
    fleet_json=$(fleet_line "$out/fleet-$1.out" 2048) || fail "invalid fleet $1 receipt"
    # Check this local receipt before the host transfers its unmodified JSON.
    fleet_report_stage=$(printf '%s\n' "$fleet_json" | awk \
        -v phase="$2" -v base="$layout_sha" -v root="$fleet_root_id" -v fleet="$fleet_sha" '
        BEGIN {
            want["phase"] = "\"" phase "\""
            want["base_sha256"] = "\"" base "\""
            want["root_id"] = "\"" root "\""
            want["fleet_sha256"] = "\"" fleet "\""
            want["original_owners"] = "2"
            want["target_owners"] = "3"
            want["moved_buckets"] = "21845"
            want["total_buckets"] = "65536"
        }
        /^\{.*\}$/ {
            n = split(substr($0, 2, length($0) - 2), fields, ",")
            for (i = 1; i <= n; i++) {
                if (split(fields[i], pair, ":") != 2 || pair[1] !~ /^"[a-z0-9_]+"$/) exit 1
                key = substr(pair[1], 2, length(pair[1]) - 2)
                if (key == "stage_sha256" && stage == "") {
                    if (length(pair[2]) != 66 || pair[2] !~ /^"[0-9a-f]+"$/) exit 1
                    stage = substr(pair[2], 2, 64)
                } else {
                    if (!(key in want) || ("x" pair[2]) != ("x" want[key])) exit 1
                    delete want[key]
                }
            }
        }
        END {
            if (stage == "" || n != 9) exit 1
            for (key in want) exit 1
            print stage
        }
    ') || fail "fleet $1 receipt has unexpected fields"
    [ -z "${fleet_stage:-}" ] || [ "$fleet_stage" = "$fleet_report_stage" ] || fail 'fleet stage changed'
    fleet_stage=$fleet_report_stage
}

fleet_reports_ready() {
    for fleet_receipt do
        wait_marker "$fleet_receipt" data
        fleet_line "/host/$fleet_receipt" 2048 >/dev/null || fail "invalid transfer $fleet_receipt"
    done
}

fleet_run() {
    if [ "$phase" = fresh ]; then
        if [ "$slot" = 1 ]; then
            run_probe fleet-seed
            emit SEEDED
        else
            wait_marker prepare-2
        fi
        fleet_cli prepare prepare "$candidate" || fail 'fleet prepare failed'
        fleet_report prepare prepared
        emit PREPARED " json=$fleet_json"

        if [ "$slot" = 1 ]; then
            fleet_rc=0
            fleet_cli refuse activate "$fleet_stage" "$out/fleet-prepare.out" "$out/fleet-prepare.out" || fleet_rc=$?
            [ "$fleet_rc" -eq 1 ] && [ ! -s "$out/fleet-refuse.out" ] &&
                grep -Fxq 'Error: "invalid or repeated disposable growth receipt"' "$out/fleet-refuse.err" ||
                fail "fleet accepted duplicate or failed unexpectedly (exit $fleet_rc)"
            fleet_cli status status || fail 'fleet status after refusal failed'
            fleet_report status prepared
            emit REFUSED
            fleet_reports_ready prepared-1 prepared-2
            fleet_cli activate activate "$fleet_stage" /host/prepared-1 /host/prepared-2 || fail 'fleet slot 1 activation failed'
        else
            wait_marker mixed
            fleet_cli still-prepared status || fail 'cannot check mixed placement'
            fleet_report still-prepared prepared
            [ "$fleet_json" = "$(fleet_line "$out/fleet-prepare.out" 2048)" ] ||
                fail 'second edge moved during mixed traffic'
            fleet_reports_ready active-1 prepared-2
            fleet_cli activate activate "$fleet_stage" /host/active-1 /host/prepared-2 || fail 'fleet slot 2 activation failed'
        fi
        fleet_report activate active
        emit ACTIVE " json=$fleet_json"
        if [ "$slot" = 1 ]; then
            run_probe fleet-mixed
            emit MIXED
        fi
    else
        fleet_cli status status || fail 'fleet active reopen status failed'
        fleet_report status active
        emit ACTIVE " json=$fleet_json"
    fi

    fleet_reports_ready active-1 active-2
    fleet_cli verify verify "$fleet_stage" /host/active-1 /host/active-2 || fail 'fleet verification failed'
    fleet_report verify active
    emit VERIFIED
    wait_marker all-active
    if [ "$slot" = 1 ]; then
        if [ "$phase" = fresh ]; then run_probe fleet-active; else run_probe fleet-reopen; fi
        emit CHECKED
    fi
}
