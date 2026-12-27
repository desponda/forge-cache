#!/usr/bin/env bash
set -euo pipefail
umask 077
export LC_ALL=C
unset CDPATH

usage() { printf '%s\n' 'Usage: run.sh [--replace] ABS_FORGE_SERVICE ABS_BAZEL ABS_SCRATCH [BASE_PORT]'; }
fail() { printf 'disposable cache trial: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
mode=outage
if [[ ${1:-} == --replace ]]; then mode=replace; shift; fi
if [[ $# != 3 && $# != 4 ]]; then usage >&2; exit 2; fi
((BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4))) ||
    fail 'requires Bash 4.4 or later'
[[ $(uname -s) == Linux && $EUID != 0 && -r /proc/self/stat ]] ||
    fail 'requires unprivileged Linux with procfs'

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/fixture.sh"
forge=$1 bazel=$2 scratch=$3 router=${4:-19000}
for path in "$forge" "$bazel"; do
    [[ $path == /* && -f $path && -x $path ]] || fail "expected an absolute executable path: $path"
done
[[ $scratch == /* && -d $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an existing owned writable absolute directory'
scratch=$(realpath -e -- "$scratch")
[[ $scratch != / ]] || fail 'refusing the filesystem root as scratch'
[[ $router =~ ^[1-9][0-9]{3,4}$ ]] && ((router >= 1024 && router <= 65531)) ||
    fail 'base port must be in 1024..65531'
owner_ports=("$((router + 1))" "$((router + 2))" "$((router + 3))" "$((router + 4))")
available=$(df -Pk -- "$scratch" | awk 'END {print $4}')
[[ $available =~ ^[0-9]+$ ]] && ((available >= 1048576)) || fail 'scratch needs 1 GiB free'
[[ $(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]') == 7f454c46 ]] &&
    grep -aFq 'A-server.jar' "$bazel" || fail 'expected a standalone Linux Bazel binary'

probe_port() {
    timeout -k 1s 2s env -i LC_ALL=C PATH=/usr/bin:/bin \
        /bin/bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$1"
}

port_closed() {
    local port=$1 result rc=0
    result=$(probe_port "$port" 2>&1) || rc=$?
    [[ $rc == 1 && $result == *'Connection refused'* ]] || fail "expected a closed loopback port $port"
}

for port in "$router" "${owner_ports[@]}"; do port_closed "$port"; done

run=$(mktemp -d -- "$scratch/forge-disposable-cache.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
mkdir -- "$run/"{home,tmp,workspace,authority}
workspace=$run/workspace
clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$run/home" TMPDIR="$run/tmp")
declare -A jobs
phase=setup

cleanup() {
    local rc=$? pid tag deadline killed
    trap - EXIT
    trap '' HUP INT TERM
    for tag in "${!jobs[@]}"; do
        kill -TERM "${jobs[$tag]}" 2>/dev/null || :
    done
    deadline=$((SECONDS + 35))
    if [[ $mode == replace ]]; then deadline=$((SECONDS + 75)); fi
    for tag in "${!jobs[@]}"; do
        pid=${jobs[$tag]}
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            kill -KILL "$pid" 2>/dev/null || :
            rc=1
            killed=$((SECONDS + 2))
            while kill -0 "$pid" 2>/dev/null && ((SECONDS < killed)); do sleep .1; done
            if kill -0 "$pid" 2>/dev/null; then
                printf 'Trial process %s (%s) did not exit.\n' "$tag" "$pid" >&2
                continue
            fi
        fi
        wait "$pid" || rc=1
    done
    if ((rc)); then printf 'Trial failed in %s. Evidence retained at %s\n' "$phase" "$run" >&2; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

start() {
    local tag=$1 port=$2 deadline line pid
    shift 2
    "${clean[@]}" "$@" >"$run/$tag.stdout" 2>"$run/$tag.stderr" &
    pid=$!
    jobs[$tag]=$pid
    deadline=$((SECONDS + 20))
    if [[ $tag == launcher-* ]]; then deadline=$((SECONDS + 120)); fi
    while ((SECONDS < deadline)); do
        kill -0 "$pid" 2>/dev/null || fail "$tag exited during startup"
        if [[ -s $run/$tag.stdout ]] && IFS= read -r line <"$run/$tag.stdout"; then
            [[ $line == "127.0.0.1:$port" ]] || fail "$tag announced an unexpected listener"
            if probe_port "$port" 2>/dev/null && kill -0 "$pid" 2>/dev/null; then return; fi
        fi
        sleep .1
    done
    fail "$tag did not become ready"
}

stop() {
    local tag=$1 port=$2 pid deadline expected=0 rc=0
    pid=${jobs[$tag]}
    kill -TERM "$pid" || fail "$tag exited before stop"
    deadline=$((SECONDS + 35))
    if [[ $tag == launcher-* ]]; then
        deadline=$((SECONDS + 75))
        expected=143
    fi
    while kill -0 "$pid" 2>/dev/null; do
        ((SECONDS < deadline)) || fail "$tag did not stop"
        sleep .1
    done
    unset 'jobs[$tag]'
    wait "$pid" || rc=$?
    [[ $rc == "$expected" ]] || fail "$tag did not stop cleanly (exit $rc)"
    port_closed "$port"
}

start_owner() {
    local slot=$1 tag=$2
    start "$tag" "${owner_ports[$slot]}" FORGE_REQUIRE_EXISTING_STORE=1 \
        "$forge" "$run/owner-$slot" "${owner_ports[$slot]}"
}

live_owner() {
    local slot=$1 tag=$2
    kill -0 "${jobs[$tag]}" 2>/dev/null && probe_port "${owner_ports[$slot]}" 2>/dev/null ||
        fail "owner $slot did not remain live"
}

store_identity() {
    stat -c '%d:%i %n' -- "$run/owner-$1" \
        "$run/owner-$1/payload.v1.seg" "$run/owner-$1/index.v1.redb"
}

build() {
    local label=$1 selection=$2 upload=$3 hits=$4 locals=$5
    local base=$run/base-$label slot size sha name file output phase_count=$((hits + locals))
    local -a targets=("//:$selection")
    if [[ $selection == both ]]; then targets=(//:affected //:healthy); fi
    phase=$label
    [[ ! -e $base && ! -L $base ]] || fail "$label would reuse its output base"
    (
        cd -- "$workspace"
        timeout -k 5s 120s "${clean[@]}" "$bazel" --batch --ignore_all_rc_files \
            --host_jvm_args=-Xmx512m --output_user_root="$run/bazel" --output_base="$base" \
            build "${targets[@]}" --noenable_bzlmod --repository_disable_download \
            --jobs=2 --color=no --curses=no --noshow_progress --spawn_strategy=local \
            --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C \
            --remote_cache="grpc://127.0.0.1:$router" --remote_accept_cached \
            --remote_local_fallback "$upload" --noexperimental_remote_cache_async \
            --noremote_cache_compression --remote_download_outputs=all \
            --execution_log_json_file="$run/$label.json"
    ) >"$run/$label.log" 2>&1 || fail "$label Bazel build failed"
    if [[ $label == outage-write ]]; then
        check_refused_uploads "$run/$label.log" || fail "expected only stopped-shard upload warnings"
    else
        local grep_status=0
        grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)' "$run/$label.log" || grep_status=$?
        [[ $grep_status == 1 ]] || fail "$label reported or obscured a cache/build error"
    fi

    # Check exact values from this phase's base before Bazel repoints bazel-bin.
    output=$(realpath -e -- "$workspace/bazel-bin") || fail "$label has no Bazel output"
    [[ $output == "$base/"* ]] || fail "$label outputs escaped their fresh base"
    while read -r slot size sha name; do
        [[ $selection == both || $name == "$selection-"* ]] || continue
        file=$output/$name.bin
        check_bytes "$file" "$size" "$sha" || fail "$label materialized wrong bytes for $name"
        printf '%s\t%s\t%s\t%s.bin\n' "$slot" "$size" "$sha" "$name"
    done < <(expected_outputs) >"$run/$label.outputs.tsv"

    timeout -k 2s 15s "${clean[@]}" "$forge" explain "$run/seed.json" "$run/$label.json" \
        >"$run/$label.explain" 2>"$run/$label.explain.stderr" || fail "$label action log did not decode"
    grep -Fxq "Records before/after: 2/$phase_count | unkeyed: 0/0 | explicitly noncacheable: 0/0" \
        "$run/$label.explain" &&
        grep -Fxq 'Before outcomes | remote hits: 0 | disk hits: 0 | local executions: 2 | remote executions: 0 | unknown outcomes: 0' \
            "$run/$label.explain" &&
        grep -Fxq "After outcomes | remote hits: $hits | disk hits: 0 | local executions: $locals | remote executions: 0 | unknown outcomes: 0" \
            "$run/$label.explain" &&
        grep -Fxq "Keys matched: $phase_count | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: $((2 - phase_count)) | after only: 0" \
            "$run/$label.explain" || fail "$label action outcomes or identities differed"
    printf '%s verified with %d remote hits and %d local executions\n' "$label" "$hits" "$locals"
}

timeout -k 2s 15s "${clean[@]}" "$bazel" --version >"$run/bazel-version" 2>&1
grep -Fxq 'bazel 7.6.1' "$run/bazel-version" || fail 'expected Bazel 7.6.1'
sha256sum -- "$forge" "$bazel" >"$run/executables.sha256"
cp -- "$here/BUILD.bazel" "$workspace/BUILD.bazel"
write_fixture "$workspace"
check_fixture "$workspace" || fail 'fixture digests or shard assignments differ'
expected_outputs >"$run/expected.outputs.tsv"

if [[ $mode == replace ]]; then
    source "$here/replace.sh"
    replace_trial
    exit 0
fi

for slot in 0 1 2 3; do
    mkdir -- "$run/owner-$slot"
    timeout -k 2s 15s "${clean[@]}" "$forge" prepare-member "$run/owner-$slot" \
        >"$run/owner-$slot.pin" 2>"$run/owner-$slot.prepare.stderr"
    [[ $(wc -l <"$run/owner-$slot.pin") -eq 1 ]] &&
        grep -Exq '[0-9a-f]{64}' "$run/owner-$slot.pin" || fail "invalid prepared pin for owner $slot"
    start_owner "$slot" "owner-$slot"
done
[[ $(sort -u -- "$run/"owner-*.pin | wc -l) -eq 4 ]] || fail 'expected four distinct owner pins'
timeout -k 2s 30s "${clean[@]}" "$forge" disposable-init "$run/authority" "${owner_ports[@]}" \
    >"$run/init.stdout" 2>"$run/init.stderr" || fail 'disposable-init failed'
start router-initial "$router" "$forge" disposable-router "$run/authority" "$router"

build seed both --remote_upload_local_results 0 2
build warm both --noremote_upload_local_results 2 0
stop owner-0 "${owner_ports[0]}"
store_identity 0 >"$run/stopped-owner.identity"
stop router-initial "$router"
start router-outage "$router" "$forge" disposable-router "$run/authority" "$router"
port_closed "${owner_ports[0]}"
for slot in 1 2 3; do live_owner "$slot" "owner-$slot"; done

build outage-affected affected --noremote_upload_local_results 0 1
port_closed "${owner_ports[0]}"
build outage-healthy healthy --noremote_upload_local_results 1 0
port_closed "${owner_ports[0]}"
build outage-write both --remote_upload_local_results 1 1
port_closed "${owner_ports[0]}"
for slot in 1 2 3; do live_owner "$slot" "owner-$slot"; done

phase=rejoin
start_owner 0 owner-0-reopened
store_identity 0 >"$run/reopened-owner.identity"
cmp -s -- "$run/stopped-owner.identity" "$run/reopened-owner.identity" ||
    fail 'owner 0 did not reopen its original store'
build restored both --noremote_upload_local_results 2 0
cmp -s -- "$run/seed.outputs.tsv" "$run/restored.outputs.tsv" || fail 'restored output evidence differed'
stop router-outage "$router"
stop owner-0-reopened "${owner_ports[0]}"
for slot in 1 2 3; do stop "owner-$slot" "${owner_ports[$slot]}"; done
printf 'FORGE_DISPOSABLE_BAZEL_PASS %s\n' "$run"
