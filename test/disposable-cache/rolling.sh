#!/usr/bin/env bash
# One standard CAS loss and replacement with two enrolled roots on one host.
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin
unset CDPATH

usage() {
    printf '%s\n' \
        'Usage: rolling.sh [--with-uploads] [--with-traffic ABS_PROBE EMPTY_CANDIDATE_VOLUME] ABS_FORGE ABS_BAZEL EXISTING_EMPTY_SCRATCH [BASE_PORT]' \
        '       rolling.sh --with-pressure [--measure-device DEVICE EMPTY_OWNER_VOLUME] ABS_FORGE ABS_BAZEL EXISTING_EMPTY_SCRATCH [BASE_PORT]' \
        '       rolling.sh --with-pod-cycle ABS_FORGE ABS_BAZEL EXISTING_EMPTY_SCRATCH [BASE_PORT]' \
        '       rolling.sh --with-growth ABS_FORGE ABS_BAZEL EXISTING_EMPTY_SCRATCH [BASE_PORT]' \
        '       rolling.sh --with-uploads --measure-device DEVICE EMPTY_OWNER_VOLUME ABS_FORGE ABS_BAZEL EXISTING_EMPTY_SCRATCH [BASE_PORT]'
}
fail() { printf 'disposable rolling: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
with_pod_cycle=0
if [[ ${1:-} == --with-pod-cycle ]]; then with_pod_cycle=1; shift; fi
with_uploads=0 with_growth=0 with_pressure=0 traffic_probe= candidate_root=
if [[ ${1:-} == --with-pressure ]]; then
    with_pressure=1; shift
fi
if [[ ${1:-} == --with-growth ]]; then
    with_growth=1; shift
fi
if [[ ${1:-} == --with-uploads ]]; then with_uploads=1; shift; fi
cost_device= cost_volume= cost_window=
if [[ ${1:-} == --with-traffic ]]; then
    [[ $# -ge 3 ]] || fail '--with-traffic requires ABS_PROBE and EMPTY_CANDIDATE_VOLUME'
    traffic_probe=$2 candidate_root=$3
    [[ $traffic_probe == /* && -f $traffic_probe && -x $traffic_probe ]] || fail 'use an absolute quorum-probe executable'
    shift 3
elif [[ ${1:-} == --measure-device ]]; then
    if (( (!with_uploads && !with_pressure) || $# < 6 )) || [[ -z $2 || -z $3 ]]; then usage >&2; exit 2; fi
    cost_device=$2 cost_volume=$3
    shift 3
fi
if ((with_pod_cycle && (with_growth || with_pressure || with_uploads || ${#traffic_probe} || ${#cost_device}))); then
    fail '--with-pod-cycle uses a separate lifecycle replay'
fi
if ((with_growth)) && ((with_uploads || ${#traffic_probe} || ${#cost_device})); then
    fail '--with-growth uses a separate two-owner workload'
fi
if ((with_pressure)) && ((with_growth || with_uploads || ${#traffic_probe})); then
    fail '--with-pressure uses a separate combined-quota workload'
fi
if [[ $# != 3 && $# != 4 ]]; then usage >&2; exit 2; fi
[[ $(uname -s) == Linux && $EUID != 0 ]] || fail 'requires unprivileged Linux'
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/fixture.sh"
source "$here/child.sh"
source "$here/rolling-uploads.sh"
source "$here/rolling-traffic.sh"
if ((with_pod_cycle)); then source "$here/rolling-pod-cycle.sh"; fi
if [[ -n $cost_device ]]; then source "$here/rolling-cost.sh"; fi
if ((with_growth)); then source "$here/rolling-growth.sh"; fi
if ((with_pressure)); then source "$here/rolling-pressure.sh"; fi
forge=$1 bazel=$2 scratch=$3 base=${4:-19000}
for bin in "$forge" "$bazel"; do
    [[ $bin == /* && -f $bin && -x $bin ]] || fail 'use absolute executable paths'
done
[[ $scratch == /* && -d $scratch && ! -L $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an existing owned writable absolute directory'
scratch=$(realpath -e -- "$scratch")
contents=$(find "$scratch" -mindepth 1 -maxdepth 1 -print -quit)
[[ $scratch != / && -z $contents ]] || fail 'scratch must be empty'
if [[ $traffic_probe ]]; then
    [[ -r /proc/$BASHPID/task/$BASHPID/children ]] || fail 'foreground evidence requires procfs child tracking'
    [[ $candidate_root == /* && -d $candidate_root && ! -L $candidate_root &&
        -O $candidate_root && -w $candidate_root ]] || fail 'candidate volume must be an owned writable absolute directory'
    candidate_root=$(realpath -e -- "$candidate_root")
    contents=$(find "$candidate_root" -mindepth 1 -maxdepth 1 -print -quit)
    [[ $candidate_root != / && -z $contents &&
        $(stat -c %d -- "$candidate_root") != "$(stat -c %d -- "$scratch")" ]] ||
        fail 'candidate volume must be empty and separate from the original stores'
    candidate_device=$(stat -c '%Hd:%Ld' -- "$candidate_root")
    [[ -e /sys/dev/block/$candidate_device ]] || fail 'candidate filesystem must be block-backed'
    candidate_identity=$(stat -c '%d:%i' -- "$candidate_root")
fi
[[ $base =~ ^[1-9][0-9]{3,4}$ ]] && ((base >= 1024 && base <= 65527)) ||
    fail 'base port must be in 1024..65527'
available=$(df -Pk -- "$scratch" | awk 'END {print $4}')
[[ $available =~ ^[0-9]+$ ]] && ((available >= 1048576)) || fail 'scratch needs 1 GiB free'
[[ $(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]') == 7f454c46 ]] &&
    grep -aFq 'A-server.jar' "$bazel" || fail 'expected a standalone Linux Bazel binary'
if [[ -n $cost_device ]]; then rolling_cost_init; fi

# Actor index is also its port offset. Index 9 is the bounded foreground
# command (Bazel or operator), with no listener.
actors=(edge-a edge-b cas-0 cas-1 cas-2 cas-3 action-a action-b candidate)
jobs=() pins=() births=()
launcher_pid=$BASHPID
launching=0 signal_status=0
dial() {
    timeout -k 1s 1s env -i LC_ALL=C PATH=/usr/bin:/bin /bin/bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$1"
}
closed() {
    local error rc=0
    error=$(dial "$1" 2>&1) || rc=$?
    [[ $rc == 1 && $error == *'Connection refused'* ]] || fail "expected closed loopback port $1"
}
for ((i = 0; i < ${#actors[@]}; i++)); do closed "$((base + i))"; done

run=$(mktemp -d -- "$scratch/forge-disposable-rolling.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
workspace=$run/workspace layout=$run/layout phase=setup
owner_home=$run
if [[ -n $cost_device ]]; then rolling_cost_open; fi
roots=("$run/root-a" "$run/root-b")
mkdir -- "$run"/{home,tmp,workspace}
clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$run/home" TMPDIR="$run/tmp" TOKIO_WORKER_THREADS=2)

stop_jobs() {
    local slot pid deadline failed=0
    for slot; do
        pid=${jobs[slot]-}
        if [[ -n $pid ]] && same_child "$pid" "${births[slot]-}"; then
            kill -TERM "$pid" 2>/dev/null || :
        fi
    done
    deadline=$((SECONDS + 12))
    for slot; do
        pid=${jobs[slot]-}
        [[ -n $pid ]] || continue
        while same_child "$pid" "${births[slot]-}" && ((SECONDS < deadline)); do sleep .1; done
        if same_child "$pid" "${births[slot]-}"; then
            printf 'Trial child %s exceeded its shutdown deadline.\n' "$pid" >&2
            if ((slot >= 9)); then
                # GNU timeout starts a process group for this foreground command.
                kill -KILL -- "-$pid" 2>/dev/null || :
            else
                kill -KILL "$pid" 2>/dev/null || :
            fi
            failed=1
        fi
    done
    deadline=$((SECONDS + 2))
    for slot; do
        pid=${jobs[slot]-}
        [[ -n $pid ]] || continue
        while same_child "$pid" "${births[slot]-}" && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            printf 'Trial child %s survived forced shutdown.\n' "$pid" >&2
            failed=1
        else
            wait "$pid" || failed=1
            unset 'jobs[slot]'
        fi
    done
    return "$failed"
}
cleanup() {
    local rc=$? failed=0
    trap '' HUP INT TERM
    trap - EXIT
    if ((with_pressure)); then stop_jobs 12 13 || failed=1; fi
    stop_jobs 10 11 || failed=1
    stop_jobs 9 || failed=1
    if [[ -n $cost_window ]]; then
        # Keep a failed build's delta when both boundaries were captured.
        # Otherwise the raw files and incomplete TSV remain as evidence.
        rolling_cost_finish failed || :
    fi
    stop_jobs 0 1 || failed=1
    stop_jobs 2 3 4 5 6 7 8 || failed=1
    if ((rc == 0)); then rc=$failed; fi
    if [[ -n $cost_device ]] && ((!with_pressure)); then
        # A complete set of counters is insufficient. Reopen, hashes and
        # orderly shutdown all have to succeed before publishing a verdict.
        local outcome=failed
        if ((rc == 0)) && [[ $phase == cleanup ]]; then outcome=passed; fi
        printf 'trial\t%s\n' "$outcome" >>"$run/outage.tsv" || rc=1
    fi
    if ((rc)); then
        printf 'Trial failed in %s. Evidence retained at %s\n' "$phase" "$run" >&2
    elif [[ $phase == cleanup ]]; then
        if ((with_pod_cycle)); then
            printf 'FORGE_DISPOSABLE_POD_CYCLE_BAZEL_PASS %s\n' "$run" || rc=1
        else
            printf 'FORGE_DISPOSABLE_ROLLING_PASS %s\n' "$run" || rc=1
        fi
    fi
    exit "$rc"
}
interrupted() {
    if ((signal_status == 0)); then signal_status=$1; fi
    if ((launching == 0)); then exit "$signal_status"; fi
}
trap cleanup EXIT
trap 'interrupted 129' HUP
trap 'interrupted 130' INT
trap 'interrupted 143' TERM

launch() {
    local slot=$1 out=$2 err=$3
    shift 3
    launching=1
    "$@" >"$out" 2>"$err" &
    jobs[slot]=$!
    local child_state child_parent child_birth
    births[slot]=
    if child_stat "${jobs[slot]}" && [[ $child_parent == "$launcher_pid" ]]; then
        births[slot]=$child_birth
    elif ((slot != 9)); then
        fail "cannot establish child identity for slot $slot"
    fi
    launching=0
    if ((signal_status)); then exit "$signal_status"; fi
}
command_to() {
    local label=$1 duration=$2 rc=0
    shift 2
    launch 9 "$run/$label.out" "$run/$label.err" timeout -k 5s "$duration" "${clean[@]}" "$@"
    rolling_traffic_mark "$label" begin
    wait "${jobs[9]}" || rc=$?
    rolling_traffic_mark "$label" end
    unset 'jobs[9]'
    if [[ -n $cost_window && $label == "$phase-bazel" ]]; then
        rolling_cost_after || fail "$cost_window invalid after sample"
    fi
    ((rc == 0)) || fail "$label failed with exit $rc"
}
operator() {
    local label=$1
    shift
    command_to "$label" 20s "$forge" "$@"
    [[ ! -s $run/$label.err ]] || fail "$label emitted diagnostics"
}
start() {
    local slot=$1 addr port=$((base + $1)) deadline label=$phase-${actors[$1]}
    shift
    closed "$port"
    launch "$slot" "$run/$label.out" "$run/$label.err" "${clean[@]}" "$@"
    deadline=$((SECONDS + 20))
    while ((SECONDS < deadline)); do
        same_child "${jobs[slot]}" "${births[slot]}" || fail "$label exited before readiness"
        if [[ -s $run/$label.out ]] && IFS= read -r -n 32 addr <"$run/$label.out"; then
            [[ $addr == "127.0.0.1:$port" ]] || fail "$label announced an unexpected listener"
            if dial "$port" 2>/dev/null; then
                printf '%s\t%d\t%d\n' "$label" "$port" "${jobs[slot]}" >>"$run/processes.tsv"
                return
            fi
        fi
        sleep .1
    done
    fail "$label readiness expired"
}
still_live() {
    local slot
    for slot; do
        same_child "${jobs[slot]}" "${births[slot]}" && dial "$((base + slot))" 2>/dev/null ||
            fail "${actors[slot]} did not stay up"
    done
}
hex_line() {
    local file=$run/$1.out value
    [[ $(wc -c <"$file") -eq 65 && $(wc -l <"$file") -eq 1 ]] || fail "$1 expected one digest"
    value=$(<"$file")
    [[ $value =~ ^[0-9a-f]{64}$ && $value != "$(printf '%064d' 0)" ]] || fail "$1 invalid digest"
    printf '%s\n' "$value"
}
actor_dir() {
    if [[ $1 == 8 && $traffic_probe ]]; then printf '%s/store\n' "$candidate_dir"
    else printf '%s/%s\n' "$owner_home" "${actors[$1]}"; fi
}
prepare() {
    local slot=$1 label=${actors[$1]} pin previous dir
    if [[ -n $cost_device ]]; then rolling_cost_check || fail 'cost volume mount changed'; fi
    dir=$(actor_dir "$slot")
    mkdir -- "$dir"
    if ((with_pod_cycle && ((slot >= 2 && slot <= 5) || slot == 8))); then
        command_to "pin-$label" 20s "${pod_limits[@]}" "$forge" pod-cycle-init "$dir" "$(pod_uid "$slot")"
        [[ ! -s $run/pin-$label.err ]] || fail "$label initialization emitted diagnostics"
    elif ((with_pressure && slot >= 2 && slot <= 5)); then
        operator "pin-$label" prepare-member --disposable "$dir"
    else
        operator "pin-$label" prepare-member "$dir"
    fi
    pin=$(hex_line "pin-$label")
    for previous in "${pins[@]+"${pins[@]}"}"; do [[ $pin != "$previous" ]] || fail 'repeated owner pin'; done
    pins[slot]=$pin
}
member() { printf '%d=%s' "$((base + $1))" "${pins[$1]}"; }
start_cas() {
    if [[ -n $cost_device ]]; then rolling_cost_check || fail 'cost volume mount changed'; fi
    if ((with_pod_cycle)); then
        start "$1" "${pod_limits[@]}" "$forge" pod-cycle-owner "$(actor_dir "$1")" \
            "$(pod_uid "$1")" "${pins[$1]}" "$((base + $1))"
    elif ((with_pressure)); then
        start "$1" "$forge" disposable-owner "$(actor_dir "$1")" "$((base + $1))" 8191 16 16
    else
        start "$1" FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 \
            "$forge" "$(actor_dir "$1")" "$((base + $1))"
    fi
}
start_edges() {
    local slot
    for slot in 0 1; do
        local -a opts=()
        if ((with_pod_cycle)); then
            mkdir -p -- "$run/spool-$slot"
            opts=(--spool "$run/spool-$slot")
        fi
        start "$slot" "$forge" disposable-live-edge "$layout" "${roots[slot]}" "$((base + slot))" --fleet "$fleet" "${opts[@]}"
    done
}

# The CLI checks complete canonical receipts on activate and verify. Inspect
# the expected local identity and transition before forwarding each file.
field() {
    local line
    line=$(grep -oE "\"$2\":[^,}]+" "$1") || return 1
    [[ $line != *$'\n'* ]] || return 1
    printf '%s\n' "${line#*:}"
}
report_head() {
    local file=$run/$1.out slot=$2 expected=$3 generation=$4 raw head
    [[ $(wc -c <"$file") -le 4096 && $(wc -l <"$file") -eq 1 ]] || fail "$1 expected a bounded report"
    raw=$(<"$file")
    [[ $raw == \{*\} && $raw != *$'\n'* ]] || fail "$1 expected a compact report"
    [[ $(field "$file" root_id) == "\"${ids[slot]}\"" &&
        $(field "$file" fleet_sha256) == "\"$fleet\"" &&
        $(field "$file" phase) == "\"$expected\"" &&
        $(field "$file" generation) == "$generation" ]] || fail "$1 unexpected placement"
    head=$(field "$file" head_sha256)
    [[ $head =~ ^\"([0-9a-f]{64})\"$ ]] || fail "$1 invalid head"
    printf '%s\n' "${BASH_REMATCH[1]}"
}
observe_active() {
    local slot label=$1 generation=$2 expected=$3
    for slot in 0 1; do
        operator "$label-$slot" disposable-live-status "$layout" "${roots[slot]}"
        [[ $(report_head "$label-$slot" "$slot" active "$generation") == "$expected" ]] ||
            fail 'active status reports disagree'
    done
    for slot in 0 1; do
        operator "$label-verify-$slot" disposable-live-verify "$layout" "${roots[slot]}" "$expected" \
            "$run/$label-0.out" "$run/$label-1.out"
        [[ $(report_head "$label-verify-$slot" "$slot" active "$generation") == "$expected" ]] ||
            fail 'fleet verification reported another head'
    done
}

build() {
    local label=$1 edge=$2 upload=$3 hits=$4 locals=$5 selection=${6:-both}
    local out output_base=$run/base-$1 slot size sha name grep_rc=0
    local -a targets=(//:affected //:healthy)
    if [[ $selection != both ]]; then targets=("//:$selection"); fi
    local records=${#targets[@]} reference=seed before_records=2 expected=$run/expected.tsv
    if [[ $selection == middle ]]; then
        before_records=1
        reference=middle-seed
        expected=$run/expected-middle.tsv
    fi
    phase=$label
    [[ ! -e $output_base && ! -L $output_base ]] || fail "$label would reuse an output base"
    if [[ -n $cost_device ]]; then rolling_cost_begin "$label"; fi
    local heap=512m lanes=2 seconds=120s
    local -a launcher=("$bazel")
    if ((with_pod_cycle)); then
        heap=384m lanes=1 seconds=90s
        launcher=(/bin/bash "$here/pod-cycle-file-limit.sh" "$bazel")
    fi
    command_to "$label-bazel" "$seconds" "${launcher[@]}" --batch --ignore_all_rc_files \
        --host_jvm_args="-Xmx$heap" --output_user_root="$run/bazel" --output_base="$output_base" \
        build "${targets[@]}" --noenable_bzlmod --repository_disable_download \
        --jobs="$lanes" --color=no --curses=no --noshow_progress --spawn_strategy=local \
        --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C \
        --remote_cache="grpc://127.0.0.1:$((base + edge))" --remote_accept_cached \
        --noremote_local_fallback --remote_retries=0 "$upload" --noexperimental_remote_cache_async \
        --noremote_cache_compression --remote_download_outputs=all \
        --execution_log_json_file="$run/$label.json"
    if [[ $label == loss-upload ]]; then
        rolling_upload_warnings "$run/$label-bazel.out" "$run/$label-bazel.err" ||
            fail "$label unexpected upload diagnostics"
    else
        grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)|java\.io\.IOException' \
            "$run/$label-bazel.out" "$run/$label-bazel.err" || grep_rc=$?
        [[ $grep_rc == 1 ]] || fail "$label reported a cache/build error"
    fi
    out=$(realpath -e -- "$workspace/bazel-bin") || fail "$label has no Bazel output"
    [[ $out == "$output_base/"* ]] || fail "$label outputs escaped the fresh base"
    while read -r slot size sha name; do
        [[ $selection == both || $name == "$selection-"* ]] || continue
        check_bytes "$out/$name.bin" "$size" "$sha" || fail "$label wrong bytes for $name"
        printf '%s\t%s\t%s\t%s.bin\n' "$slot" "$size" "$sha" "$name"
    done <"$expected" >"$run/$label.outputs.tsv"
    [[ $(wc -l <"$run/$label.outputs.tsv") == "$((2 * records))" ]] ||
        fail "$label missing output evidence"
    operator "$label-explain" explain "$run/$reference.json" "$run/$label.json"
    out=$run/$label-explain.out
    grep -Fxq "Records before/after: $before_records/$records | unkeyed: 0/0 | explicitly noncacheable: 0/0" "$out" &&
        grep -Fxq "After outcomes | remote hits: $hits | disk hits: 0 | local executions: $locals | remote executions: 0 | unknown outcomes: 0" "$out" &&
        grep -Fxq "Keys matched: $records | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: $((before_records - records)) | after only: 0" "$out" ||
        fail "$label action outcomes or identities differed"
    if [[ -n $cost_window ]]; then
        # Derive compute weights outside the measured device window.
        # A missing duration stays unknown in the weighted report.
        operator "$cost_window-weighted" explain --weighted "$run/seed.json" "$run/$label.json"
        rolling_cost_finish verified "$label" || fail "$label cost evidence differs from seed"
    fi
    if ((with_pod_cycle)); then pod_cycle_scratch; fi
    printf '%s verified with %d remote hits and %d local executions\n' "$label" "$hits" "$locals"
}

cd -- "$workspace"
command_to bazel-version 15s "$bazel" --version
grep -Fxq 'bazel 7.6.1' "$run/bazel-version.out" || fail 'expected Bazel 7.6.1'
binaries=("$forge" "$bazel")
if [[ $traffic_probe ]]; then binaries+=("$traffic_probe"); fi
sha256sum -- "${binaries[@]}" >"$run/binaries.sha256"
cp -- "$here/BUILD.bazel" "$workspace/BUILD.bazel"
write_fixture "$workspace"
expected_outputs >"$run/expected.tsv"
[[ $(wc -l <"$run/expected.tsv") == 4 ]] || fail 'expected four output digests'
check_fixture "$workspace" || fail 'fixture digests or slot assignments differ'
base_cas=(2 3 4 5)
if ((with_growth)); then
    base_cas=(2 3)
    rolling_growth_fixture
fi
for i in "${base_cas[@]}" 6 7; do prepare "$i"; done
cas_members=$(member "${base_cas[0]}")
for i in "${base_cas[@]:1}"; do cas_members+=",$(member "$i")"; done
if ((with_pod_cycle)); then
    for i in "${base_cas[@]}"; do start_cas "$i"; done
    operator layout disposable-turnover-layout "$layout" "$cas_members" "$(member 6),$(member 7)"
elif ((with_pressure)); then
    pressure_start_layout || fail 'typed rolling layout setup failed'
else
    operator layout disposable-layout "$layout" "$cas_members" "$(member 6),$(member 7)"
fi
sha256sum -- "$layout" >"$run/layout.sha256"
if ((!with_pressure && !with_pod_cycle)); then
    for i in "${base_cas[@]}"; do start_cas "$i"; done
fi
start_action() {
    local -a opts=()
    if ((with_pressure)); then opts=(--turnover 1 65536); fi
    start "$1" "$forge" disposable-actions "$layout" "$((base + $1))" "$(actor_dir "$1")" "${opts[@]}"
}
for i in 6 7; do
    operator "bind-${actors[i]}" disposable-bind "$layout" "$((base + i))" "$owner_home/${actors[i]}"
    start_action "$i"
done
for i in 0 1; do
    operator "init-$i" disposable-live-init "$layout" "${roots[i]}" --rolling 2
    ids[i]=$(hex_line "init-$i")
done
[[ ${ids[0]} != "${ids[1]}" ]] || fail 'root IDs must be distinct'
# Index zero is the sole initiator. Move each path with its durable ID.
if [[ ${ids[1]} < ${ids[0]} ]]; then
    ids=("${ids[1]}" "${ids[0]}")
    roots=("${roots[1]}" "${roots[0]}")
fi
for i in 0 1; do
    operator "fleet-$i" disposable-live-bind "$layout" "${roots[i]}" "${ids[0]},${ids[1]}"
done
fleet=$(hex_line fleet-0)
[[ $(hex_line fleet-1) == "$fleet" ]] || fail 'fleet bindings disagree'
start_edges
operator genesis-first disposable-live-status "$layout" "${roots[0]}"
genesis=$(report_head genesis-first 0 active 0)
observe_active genesis 0 "$genesis"

if ((with_pressure)); then
    rolling_pressure_run
    exit 0
fi

build seed 0 --remote_upload_local_results 0 2
build warm 1 --noremote_upload_local_results 2 0
if ((with_pod_cycle)); then pod_cycle_reopen; fi
rolling_traffic_begin
if ((with_uploads)); then
    rolling_upload_loss
else
    phase=owner-loss
    still_live 0 1 "${base_cas[@]}" 6 7
    if ((with_pod_cycle)); then
        pod_cycle_crash
    else
        stop_jobs 2 || fail 'original CAS owner did not stop cleanly'
    fi
    closed "$((base + 2))"
    rolling_traffic_checkpoint outage
    # Only affected-a routes to slot zero. Both actions still have exact output
    # bytes, but one must execute locally while uploads are disabled.
    build loss-healthy 1 --noremote_upload_local_results 1 0 healthy
    build loss-affected 1 --noremote_upload_local_results 0 1 affected
fi

phase=replace
if [[ $traffic_probe ]]; then
    [[ $(stat -c '%d:%i' -- "$candidate_root") == "$candidate_identity" ]] || fail 'candidate volume changed'
    candidate_dir=$(mktemp -d -- "$candidate_root/forge-rolling-candidate.XXXXXXXX")
    [[ $(stat -c '%Hd:%Ld' -- "$candidate_dir") == "$candidate_device" ]] || fail 'candidate volume changed'
    stat -c '%d:%i %n' -- "$candidate_dir" "$run/cas-0" >"$run/traffic/volumes.tsv"
fi
prepare 8
if ((with_pod_cycle)); then pod_cycle_replacement_fences; fi
start_cas 8
replacement=("$(member 8)" "$run/genesis-0.out" "$run/genesis-1.out")
operator prepared-0 disposable-live-replace "$layout" "${roots[0]}" "$genesis" 0 "${pins[2]}" "${replacement[@]}"
head=$(report_head prepared-0 0 prepared 1)
operator prepared-1 disposable-live-replace "$layout" "${roots[1]}" "$genesis" 0 "${pins[2]}" "${replacement[@]}" \
    "$run/prepared-0.out"
[[ $head != "$genesis" && $(report_head prepared-1 1 prepared 1) == "$head" ]] || fail 'prepared heads disagree'
rolling_traffic_checkpoint prepared
operator active-0 disposable-live-activate "$layout" "${roots[0]}" "$head" "$run/prepared-0.out" "$run/prepared-1.out"
[[ $(report_head active-0 0 active 1) == "$head" ]] || fail 'first activation reported another head'
rolling_traffic_checkpoint mixed
operator active-1 disposable-live-activate "$layout" "${roots[1]}" "$head" "$run/active-0.out" "$run/prepared-1.out"
[[ $(report_head active-1 1 active 1) == "$head" ]] || fail 'second activation reported another head'
observe_active replaced 1 "$head"
rolling_traffic_checkpoint promoted
if [[ -n $cost_device ]]; then
    # Keep the replacement empty for the first pass, then let the same
    # two-target workload repopulate it from another fresh Bazel base.
    build rebuild 0 --noremote_upload_local_results 1 1
    build refill 0 --remote_upload_local_results 1 1
else
    build refill 0 --remote_upload_local_results 0 1 affected
fi
if ((with_uploads)); then rolling_upload_warm
elif [[ $traffic_probe ]]; then build warm-live 1 --noremote_upload_local_results 2 0
fi
rolling_traffic_checkpoint refilled
rolling_traffic_finish
if [[ $traffic_probe ]]; then
    [[ $(stat -c '%d:%i' -- "$candidate_root") == "$candidate_identity" ]] || fail 'candidate volume changed'
fi
still_live 0 1 "${base_cas[@]:1}" 6 7 8
closed "$((base + 2))"
if ((with_growth)); then
    rolling_growth_run
else
    phase=reopen
    stop_jobs 0 1 || fail 'edges did not stop cleanly'
    if [[ -n $cost_device ]] || ((with_pod_cycle)); then
        stop_jobs 8 || fail 'replacement owner did not stop cleanly'
        start_cas 8
    fi
    start_edges
    observe_active reopened 1 "$head"
    build reopen-a 0 --noremote_upload_local_results 2 0
    build reopen-b 1 --noremote_upload_local_results 2 0
    still_live 0 1 3 4 5 6 7 8
    closed "$((base + 2))"
fi
sha256sum -c -- "$run/layout.sha256" "$run/binaries.sha256" >"$run/final.check"
if [[ -n $cost_device ]]; then
    [[ $(wc -l <"$run/outage.tsv") -eq 5 ]] || fail 'expected four measured build windows'
fi
if ((with_pod_cycle)); then
    sha256sum -c -- "$run/lost-owner.sha256" >"$run/lost-owner.check"
    pod_cycle_scratch
fi
phase=cleanup
stop_jobs 0 1 && stop_jobs 3 4 5 6 7 8 || fail 'trial services did not stop cleanly'
