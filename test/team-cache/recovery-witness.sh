#!/bin/bash
# Collect canary evidence on an isolated, already installed standard Linux kit.

read_probe() {
    local label=$1 mode=$2 port=$3 id=$4
    timeout -k 2s 50s "${clean[@]}" "$probe" "$mode" "$port" "$id" 1 >"$out/$label.$port.json" 2>"$out/$label.$port.err"
}
audit() {
    local cohort=$1 id=$2 present=$3 router_cmd=missing owner_cmd=owner-absent port
    if [[ $present == yes ]]; then router_cmd=verify; owner_cmd=owner-audit; fi
    read_probe "$cohort" "$router_cmd" 19000 "$id"
    for port in 19101 19102 19103; do
        read_probe "$cohort" "$owner_cmd" "$port" "$id"
    done
}

# The portable fixture sources only the probe receipt producer.
[[ ${BASH_SOURCE[0]} == "$0" ]] || return 0

set -euo pipefail
umask 077
export LC_ALL=C
unset CDPATH
die() { printf 'team recovery witness: %s\n' "$*" >&2; exit 1; }

[[ $# == 6 && $1 == --disposable-user ]] ||
    die "usage: $0 --disposable-user init|seed-a|seed-b|a|b|rollback|restore|backend-b|backend-rollback|backend-restore ABS_RUN ABS_BAZEL ABS_BAZEL_EVIDENCE ABS_QUORUM_PROBE"
[[ $(uname -s) == Linux && $EUID != 0 && (${BASH_VERSINFO[0]} -gt 4 || (${BASH_VERSINFO[0]} -eq 4 && ${BASH_VERSINFO[1]} -ge 4)) ]] ||
    die 'requires a disposable unprivileged Linux user and Bash 4.4+'
phase=$2 run=$3 bazel=$4 bazel_evidence=$5 probe=$6
login=$(getent passwd "$EUID")
IFS=: read -r _ _ _ _ _ login_home _ <<<"$login"
[[ $HOME == "$login_home" && $HOME == "$(realpath -e -- "$HOME")" ]] ||
    die 'expected the canonical test user home'
[[ $run == /* && -d $run && ! -L $run && -O $run && $(stat -c %a -- "$run") == 700 &&
    $(realpath -e -- "$run") == "$run" ]] || die 'expected a canonical private evidence directory'
for tool in "$bazel" "$bazel_evidence" "$probe"; do
    [[ $tool == /* && -f $tool && -x $tool ]] || die "expected an absolute executable: $tool"
done
for tool in jq sha256sum timeout; do command -v "$tool" >/dev/null || die "missing $tool"; done

root=$HOME/.local/state/forge-team-cache
config=$root/quorum.conf
service=$HOME/.local/bin/forge-service
etcdctl=$HOME/.local/bin/etcdctl
client=$run/client
out=$run/$phase
case $run/ in "$root/"*) die 'keep evidence outside the installed state root' ;; esac
case $phase in
    init|seed-a|seed-b|a|b|rollback|restore|backend-b|backend-rollback|backend-restore) ;;
    *) die "unknown phase: $phase" ;;
esac

if [[ $phase == init ]]; then
    mkdir -- "$client"
    mkdir -- "$client/home" "$client/tmp"
    timeout -k 2s 10s "$bazel_evidence" fixture "$client"
    for app in shop isolated shared; do
        printf '// %s %s original\n' "${run##*/}" "$app" >"$client/fixture/$app.js"
    done
    exit 0
fi
[[ -d $client/fixture && ! -L $client && -x $service && -x $etcdctl ]] ||
    die 'initialize the evidence directory and verify the installed kit first'
[[ -f $root/bootstrap.complete && ! -L $root/bootstrap.complete &&
   -f $config && ! -L $config ]] || die 'missing strict-reopen state'
printf 'forge-team-cache-v1\n' | cmp -s "$root/bootstrap.complete" - ||
    die 'only the installed standard profile is in scope'
printf 'forge-catalog-config-2a\0' | cmp -s -n 24 -- "$config" - ||
    die 'expected the original standard two-ack bootstrap'
for path in "$root/extra.claimed" "$root/extra.complete" "$root/owner-"[456] \
    "$root"/owner-*.reuse-gaps "$HOME/.local/bin/.forge-team-data-volume" "${root%/*}/.forge-team-data-volume"; do
    [[ ! -e $path && ! -L $path ]] || die "unexpected optional state: $path"
done
mkdir -- "$out"

clean=(env -i PATH=/usr/bin:/bin LC_ALL=C)
quorum() {
    local verb=$1
    shift
    timeout -k 2s 25s "${clean[@]}" FORGE_MIRROR_ACKS=2 "$service" "$verb" "$config" "$@"
}
snapshot() {
    local kind
    quorum quorum-status >"$out/status.json" 2>"$out/status.err"
    jq -e '
        .state == "active" and .acks == 2 and .generation == 1 and .aborts == 0
        and .groups == [[19101,19102,19103]] and .repairs == 0
        and .destination == null and .worker_revision == null
        and (has("receipt_serial") or has("receipt_lanes") or has("rebuilding_slot") | not)
    ' "$out/status.json" >/dev/null || die 'expected the original active debt-free two-ack triple'
    quorum quorum-capacity >"$out/capacity.json" 2>"$out/capacity.err"
    jq -e '.complete == true and .acks == 2 and .catalog.repairs.used == "0"
        and .replacement_history.used == "0"' "$out/capacity.json" >/dev/null ||
        die 'expected complete capacity, no repair debt and no replacement history'
    for kind in receipts actions; do
        quorum quorum-inventory "$kind" 64 - >"$out/$kind.json" 2>"$out/$kind.err"
        jq -e '.remaining == 0 and has("next_cursor") and .next_cursor == null' \
            "$out/$kind.json" >/dev/null || die 'this small fixture must fit one inventory page'
    done
    timeout -k 2s 10s "${clean[@]}" "$etcdctl" \
        --endpoints=http://127.0.0.1:2379,http://127.0.0.1:2381,http://127.0.0.1:2383 \
        --write-out=simple member list >"$out/voters.txt"
    sha256sum -- "$config" | cut -d ' ' -f 1 >"$out/bootstrap.sha256"
    local volume
    for volume in "$root" "$root/owner-"{1,2,3} "$root/voter-"{1,2,3}; do
        [[ -d $volume && ! -L $volume && -O $volume ]] ||
            die "expected an original owned role directory: $volume"
        stat -c '%d:%i' -- "$volume"
    done >"$out/volumes.txt"
}

build() {
    local variant=$1 upload=$2 label=$phase-$1
    shift 2
    [[ ! -e $client/$label && ! -L $client/$label && ! -e $client/$label.json &&
        ! -L $client/$label.json ]] || die "Bazel phase already exists: $label"
    printf '// %s admin %s\n' "${run##*/}" "$variant" >"$client/fixture/admin.js"
    (
        cd -- "$client/fixture"
        timeout -k 5s 90s "${clean[@]}" HOME="$client/home" TMPDIR="$client/tmp" \
            "$bazel" --ignore_all_rc_files --batch --host_jvm_args=-Xmx512m \
            --output_user_root="$client/user" --output_base="$client/$label" build \
            --noenable_bzlmod --repository_disable_download --jobs=3 \
            --noexperimental_remote_cache_async --noremote_cache_compression \
            --remote_cache=grpc://127.0.0.1:19000 --remote_download_outputs=all \
            --remote_accept_cached "$upload" --output_groups=+source_index \
            --execution_log_json_file="$client/$label.json" //:all
    ) >"$out/$variant.log" 2>&1 || die "Bazel $label failed; see $out/$variant.log"
    if grep -Eiq 'error:|fatal:|warning:.*(cache|rpc|upload|remote)|fallback.*local|local.*fallback|falling back to local' \
            "$out/$variant.log"; then
        die "Bazel $label emitted a cache diagnostic"
    fi
    timeout -k 2s 10s "$bazel_evidence" verify "$client" "$label" --index "$@" >"$out/$variant.bazel"
}

snapshot
case $phase in
    backend-*)
        expected=a
        if [[ $phase == backend-rollback ]]; then expected=b; fi
        cmp -- "$out/bootstrap.sha256" "$run/$expected/bootstrap.sha256"
        if [[ $phase != backend-restore ]]; then
            cmp -- "$out/volumes.txt" "$run/$expected/volumes.txt"
        fi
        sort "$out/voters.txt" >"$out/voters.sorted"
        sort "$run/$expected/voters.txt" >"$out/voters.expected"
        cmp -- "$out/voters.sorted" "$out/voters.expected"
        for kind in status receipts actions; do
            # Only the top-level inventory observation cut can advance.
            filter=.
            [[ $kind == status ]] || filter='del(.revision)'
            jq -cS "$filter" "$out/$kind.json" >"$out/$kind.normalized"
            jq -cS "$filter" "$run/$expected/$kind.json" >"$out/$kind.expected"
            cmp -- "$out/$kind.normalized" "$out/$kind.expected"
        done
        filter='{schema,state,generation,revision,acks,complete,catalog,replacement_history,
            pins:[.groups[].owners[] | {port,expected_member,status}]}'
        jq -cS "$filter" "$out/capacity.json" >"$out/capacity.normalized"
        jq -cS "$filter" "$run/$expected/capacity.json" >"$out/capacity.expected"
        cmp -- "$out/capacity.normalized" "$out/capacity.expected"
        ;;
    seed-a)
        read_probe early missing 19000 1
        read_probe late missing 19000 2
        build early --remote_upload_local_results admin.bundle admin.sources \
            isolated.bundle isolated.sources shop.bundle shop.sources
        read_probe early-seed seed 19000 1
        ;;
    seed-b)
        read_probe early verify 19000 1
        read_probe late missing 19000 2
        build early --noremote_upload_local_results
        build late --remote_upload_local_results admin.bundle admin.sources
        read_probe late-seed seed 19000 2
        ;;
    a|restore)
        audit early 1 yes
        audit late 2 no
        build early --noremote_upload_local_results
        build late --noremote_upload_local_results admin.bundle admin.sources
        ;;
    b|rollback)
        audit early 1 yes
        audit late 2 yes
        build early --noremote_upload_local_results
        build late --noremote_upload_local_results
        ;;
esac
