# Combined CAS and record quotas on an enrolled rolling fleet. Sourced by rolling.sh.
pressure_start_layout() {
    local slot
    # The turnover layout command probes all typed CAS listeners before publication.
    for slot in "${base_cas[@]}"; do start_cas "$slot" || return 1; done
    operator layout disposable-turnover-layout "$layout" "$cas_members" "$(member 6),$(member 7)"
}

pressure_rows() {
    [[ -f $1 && ! -L $1 && $(wc -c <"$1") -le 1048576 ]] || return 1
    awk -v mode=spawn -f "$here/pressure-evidence.awk" "$1"
}

pressure_slot() { printf '%d\n' "$((16#${1:0:2} % $2))"; }

pressure_payload() {
    local name=$1 expected_slot=$2 other=${3:-} i digest
    for ((i=0; i<128; i++)); do
        printf '%-4096s' "forge rolling pressure v1 $name $i" >"$name.txt"
        digest=$(sha256sum <"$name.txt") || return 1
        digest=${digest%% *}
        if [[ $digest != "$other" && $(pressure_slot "$digest" 4) == "$expected_slot" ]]; then
            printf '%s\n' "$digest"
            return
        fi
    done
    return 1
}

pressure_args() {
    local tag=$1 edge=$2 upload=$3
    shift 3
    [[ ! -e $run/base-$tag && ! -L $run/base-$tag ]] || fail "reused output base for $tag"
    pressure_bazel=(/bin/bash -c 'ulimit -f 262144; exec "$@"' bash "$bazel" --batch --ignore_all_rc_files --host_jvm_args=-Xmx384m
        --output_user_root="$run/pressure-bazel-$edge" --install_base="$run/pressure-install"
        --output_base="$run/base-$tag"
        build "$@" --noenable_bzlmod --repository_disable_download --jobs=1
        --color=no --curses=no --noshow_progress --spawn_strategy=local
        --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C --symlink_prefix=/
        --remote_cache="grpc://127.0.0.1:$((base + edge))" --remote_accept_cached
        --noremote_local_fallback --remote_retries=0 "$upload" --noexperimental_remote_cache_async
        --noremote_cache_compression --remote_download_outputs=all
        --execution_log_json_file="$run/$tag.json")
}

pressure_log_clean() {
    local rc=0
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)|java\.io\.IOException' "$@" || rc=$?
    [[ $rc == 1 ]]
}

pressure_build_check() {
    local tag=$1 target=$2 expected=$3 row name hash size outcome output ref data file
    pressure_log_clean "$run/$tag.out" "$run/$tag.err" || fail "$tag cache or build diagnostic"
    row=$(pressure_rows "$run/$tag.json") || fail "$tag invalid execution log"
    [[ $row != *$'\n'* ]] || fail "$tag unexpected extra action"
    IFS=$'\t' read -r name hash size outcome output <<<"$row"
    [[ $name == "$target" && $outcome == "$expected" ]] || fail "$tag wrong action outcome"
    ref=$(awk -F '\t' -v target="$target" '$1==target {print $2 "/" $3}' "$run/plan.tsv")
    [[ $hash/$size == "$ref" ]] || fail "$tag changed action identity"
    data=${target:0:1}
    if [[ $target == hot ]]; then data=hot; fi
    file=$(realpath -e -- "$run/base-$tag/execroot/pressure/$output") ||
        fail "$tag missing output"
    [[ $file == "$run/base-$tag/"* ]] &&
        check_bytes "$run/base-$tag/execroot/pressure/$output" 4096 "${payloads[$data]}" ||
        fail "$tag wrong output bytes"
    printf '%s\t%s\t%s\t%s\n' "$tag" "$name" "$hash/$size" "$outcome" >>"$run/pressure-builds.tsv"
}

pressure_exit() {
    local tag=$1 lane=$2 rc=$3 diagnostic=failed
    printf '%s\t%s\t%d\n' "$tag" "$lane" "$rc" >>"$run/pressure-exits.tsv"
    ((rc)) || return 0
    if grep -Eiq 'CacheNotFoundException|cannot download .* from (the )?remote cache' \
        "$run/$tag.out" "$run/$tag.err"; then diagnostic=download-error; fi
    printf '%s\t%s\t%s\n' "$tag" "$lane" "$diagnostic" >>"$run/pressure-failures.tsv"
    return 1
}

pressure_serial() {
    local tag=$1 target=$2 upload=$3 expected=$4 edge=$5 rc=0
    phase=$tag
    pressure_args "$tag" "$edge" "$upload" "//:$target"
    launch 9 "$run/$tag.out" "$run/$tag.err" timeout -k 5s 90s "${clean[@]}" "${pressure_bazel[@]}"
    wait "${jobs[9]}" || rc=$?
    unset 'jobs[9]'
    pressure_exit "$tag" serial "$rc" || fail "$tag build failed"
    pressure_build_check "$tag" "$target" "$expected"
}

pressure_calibrate() {
    local family target i name hash size outcome out hot_slot
    local -a targets=(//:hot) same=() changed=()
    mkdir "$run/pressure"
    cd -- "$run/pressure"
    printf 'workspace(name = "pressure")\n' >WORKSPACE
    declare -gA payloads
    payloads[hot]=$(pressure_payload hot 1)
    payloads[a]=$(pressure_payload a 0)
    payloads[c]=$(pressure_payload c 0 "${payloads[a]}")
    printf 'genrule(name="hot", srcs=["hot.txt"], outs=["hot.bin"], cmd="cp $< $@")\n' >BUILD.bazel
    for family in a c; do
        for ((i=0; i<16; i++)); do
            target=$family$i
            printf 'genrule(name="%s", srcs=["%s.txt"], outs=["%s.bin"], cmd="cp $< $@")\n' "$target" "$family" "$target" >>BUILD.bazel
            targets+=("//:$target")
        done
    done
    pressure_args calibration 0 --noremote_upload_local_results "${targets[@]}"
    command_to calibration 90s "${pressure_bazel[@]}"
    pressure_log_clean "$run/calibration.out" "$run/calibration.err" || fail 'calibration diagnostic'
    pressure_rows "$run/calibration.json" >"$run/plan.tsv" || fail 'invalid calibration ledger'
    awk -F '\t' 'NF!=5 || seen[$1]++ || keys[$2]++ || $4!="local" {exit 1}
        END {if (NR!=33) exit 1}' "$run/plan.tsv" || fail 'incomplete calibration coverage'
    hash=$(awk -F '\t' '$1=="hot" {print $2}' "$run/plan.tsv")
    [[ $hash =~ ^[0-9a-f]{64}$ ]] || fail 'missing hot calibration action'
    hot_slot=$(pressure_slot "$hash" 2)
    while IFS=$'\t' read -r name hash size outcome out; do
        [[ $name != hot && $(pressure_slot "$hash" 2) != "$hot_slot" ]] || continue
        case $name in a*) same+=("$name") ;; c*) changed+=("$name") ;; esac
    done < <(sort "$run/plan.tsv")
    ((${#same[@]} >= 2 && ${#changed[@]} >= 1)) || fail 'bounded calibration lacks same-shard edits'
    first=${same[0]} metadata=${same[1]} payload=${changed[0]}
    printf 'hot\thot\nseed\t%s\nmetadata\t%s\npayload\t%s\n' "$first" "$metadata" "$payload" >"$run/selected.tsv"
}

# Wrappers share a release gate, but launch separate Bazel output roots.
pressure_child() {
    local gate=$1 label=$2 deadline=$((SECONDS + 10)) rc=0
    shift 2
    rolling_traffic_tick >"$gate/$label.ready" || return 1
    while [[ ! -f $gate/go ]]; do
        ((SECONDS < deadline)) || return 124
        sleep .02
    done
    local start end
    start=$(rolling_traffic_tick) || return 1
    "$@" || rc=$?
    end=$(rolling_traffic_tick) || return 1
    printf '%s\t%s\t%s\t%d\n' "$label" "$start" "$end" "$rc" >"$gate/$label.tsv"
    return "$rc"
}

pressure_overlap() {
    awk -F '\t' '
        function valid(n) { return length(n) >= 3 && length(n) <= 12 && n ~ /^[0-9]+$/ }
        NR==1 { if (NF!=1 || !valid($1)) exit 1; go=$1+0; next }
        {
            if (NF!=4 || $1 != (NR==2 ? "read" : "edit") || !valid($2) ||
                !valid($3) || $2+0<go || $3+0<=$2+0 || $3-$2>9500 || $4!="0") exit 1
            start[NR]=$2+0; end[NR]=$3+0
        }
        END {
            if (NR!=3 || !end[2] || !end[3]) exit 1
            left=start[2]>start[3] ? start[2] : start[3]
            right=end[2]<end[3] ? end[2] : end[3]
            if (right<=left) exit 1
            printf "overlap_ms=%d read_launch_ms=%d edit_launch_ms=%d read_build_ms=%d edit_build_ms=%d\n",
                10*(right-left),10*(start[2]-go),10*(start[3]-go),10*(end[2]-start[2]),10*(end[3]-start[3])
        }
    ' "$@"
}

pressure_pair() {
    local wave=$1 target=$2 gate=$run/$1 deadline slot lane rc failed=0 before after
    mkdir "$gate"
    phase=$wave
    if [[ -n $cost_device ]]; then
        before=$(rolling_cost_snapshot "$gate/before.stat") || fail 'invalid pressure device sample'
    fi
    for lane in read edit; do
        if [[ $lane == read ]]; then
            slot=12
            pressure_args "$wave-read" 0 --noremote_upload_local_results //:hot
        else
            slot=13
            pressure_args "$wave-edit" 1 --remote_upload_local_results "//:$target"
        fi
        launch "$slot" "$run/$wave-$lane.out" "$run/$wave-$lane.err"             timeout -k 5s 90s "${clean[@]}" /bin/bash -c             'source "$1/rolling-traffic.sh"; source "$1/rolling-pressure.sh"; shift; pressure_child "$@"'             bash "$here" "$gate" "$lane" "${pressure_bazel[@]}"
    done
    deadline=$((SECONDS + 10))
    until [[ -s $gate/read.ready && -s $gate/edit.ready ]]; do
        ((SECONDS < deadline)) || fail "$wave workers did not reach launch gate"
        sleep .02
    done
    rolling_traffic_tick >"$gate/release"
    mv -- "$gate/release" "$gate/go"
    for lane in read edit; do
        slot=12
        if [[ $lane == edit ]]; then slot=13; fi
        rc=0
        wait "${jobs[slot]}" || rc=$?
        unset 'jobs[slot]'
        pressure_exit "$wave-$lane" "$lane" "$rc" || failed=1
    done
    if [[ -n $cost_device ]]; then
        after=$(rolling_cost_snapshot "$gate/after.stat") || fail 'invalid pressure device sample'
        rolling_cost_continues "$before" "$after" || fail 'device counters reset'
        printf '%s\t%s\t%s\n' "$wave" "$before" "$after" >>"$run/pressure-device.tsv"
        printf '%s\n%s\n' "$before" "$after" >"$gate/device.bounds"
    fi
    ((!failed)) || fail "$wave build failed (see exit and diagnostic ledgers)"
    pressure_overlap "$gate/go" "$gate/read.tsv" "$gate/edit.tsv" >"$gate/overlap" ||
        fail "$wave no proved Bazel invocation overlap"
    pressure_build_check "$wave-read" hot hit
    pressure_build_check "$wave-edit" "$target" local
}

pressure_finish_wave() {
    local wave=$1 data=$2 before after
    pressure_capacity "$wave-capacity" "$data" || return 1
    if [[ -n $cost_device ]]; then
        {
            IFS= read -r before && IFS= read -r after
        } <"$run/$wave/device.bounds" || return 1
        pressure_device_counts "$before" "$after" >"$run/$wave/device.cost.next" || return 1
        mv -- "$run/$wave/device.cost.next" "$run/$wave/device.cost"
    fi
}

# The pinned device helper already checked canonical u64 and monotonicity.
# Bound POSIX shell arithmetic explicitly and leave per-build ratios exact.
pressure_device_counts() {
    local -a before after
    local i old new sectors read_bytes write_bytes
    read -r -a before <<<"$1"
    read -r -a after <<<"$2"
    for i in 0 2 4 6 16; do
        old=${before[i]:-0} new=${after[i]:-0}
        if ((${#old} > 18 || ${#new} > 18)); then return 1; fi
    done
    sectors=$((after[2]-before[2]))
    ((sectors >= 0 && sectors <= 18014398509481983)) || return 1
    read_bytes=$((sectors*512))
    sectors=$((after[6]-before[6]))
    ((sectors >= 0 && sectors <= 18014398509481983)) || return 1
    write_bytes=$((sectors*512))
    printf 'verified_builds=2 reads=%d writes=%d read_bytes=%d write_bytes=%d\n' \
        "$((after[0]-before[0]))" "$((after[4]-before[4]))" "$read_bytes" "$write_bytes"
    if ((${#after[@]} == 17)); then
        printf 'flushes=%d\n' "$((after[16]-before[16]))"
    else
        printf 'flushes=unknown\n'
    fi
}

pressure_segment() {
    local payload=$1 digest=$2 segment=$3 bytes
    check_bytes "$payload.txt" 4096 "$digest" || return 1
    [[ -f $segment && ! -L $segment ]] || return 1
    bytes=$(wc -c <"$segment") || return 1
    ((bytes >= 4096 && bytes <= 8191)) || return 1
    # The physical witness is supplementary. An independently verified
    # Bazel hit proves that the exact artifact is still indexed and readable.
    grep -aFq -f "$payload.txt" -- "$segment"
}

pressure_capacity() {
    local tag=$1 data=$2 totals
    operator "$tag" disposable-live-capacity "$layout" "${roots[0]}" --require-writable
    [[ $(wc -c <"$run/$tag.out") -le 16384 ]] &&
        totals=$(awk -v mode=capacity -v head="$genesis" -f "$here/pressure-evidence.awk" "$run/$tag.out") ||
        fail "$tag incomplete, mismatched or over-limit capacity evidence"
    pressure_segment "$data" "${payloads[$data]}" "$(actor_dir 2)/payload.v1.seg" &&
        pressure_segment hot "${payloads[hot]}" "$(actor_dir 3)/payload.v1.seg" ||
        fail "$tag incorrect segment payload witnesses"
    printf '%s\t%s\n' "$tag" "$totals" >>"$run/pressure-usage.tsv"
}

rolling_pressure_run() {
    pressure_calibrate
    local ro=--noremote_upload_local_results rw=--remote_upload_local_results slot
    pressure_serial hot-seed hot "$rw" local 0
    pressure_serial first-seed "$first" "$rw" local 1
    pressure_serial first-hit "$first" "$ro" hit 0
    pressure_capacity seed-capacity a
    pressure_pair metadata-wave "$metadata"
    pressure_serial action-only-miss "$first" "$ro" local 1
    pressure_serial metadata-hit "$metadata" "$ro" hit 0
    pressure_finish_wave metadata-wave a || fail 'incomplete metadata pressure evidence'
    pressure_pair payload-wave "$payload"
    pressure_serial payload-hit "$payload" "$ro" hit 0
    pressure_finish_wave payload-wave c || fail 'incomplete payload pressure evidence'

    phase=pressure-reopen
    stop_jobs 0 1 && stop_jobs 2 3 4 5 6 7 || fail 'pressure fleet did not stop cleanly'
    for slot in 2 3 4 5; do start_cas "$slot"; done
    for slot in 6 7; do start_action "$slot"; done
    start_edges
    observe_active pressure-reopened 0 "$genesis"
    pressure_capacity reopen-capacity c
    pressure_serial reopen-hot hot "$ro" hit 1
    pressure_serial reopen-payload "$payload" "$ro" hit 0
    pressure_serial reopen-retired "$metadata" "$ro" local 1
    pressure_capacity final-capacity c
    [[ $(wc -l <"$run/pressure-builds.tsv") -eq 13 &&
        $(wc -l <"$run/pressure-exits.tsv") -eq 13 ]] || fail 'incomplete pressure build ledger'
    sha256sum -c -- "$run/layout.sha256" "$run/binaries.sha256" >"$run/final.check"
    stop_jobs 0 1 && stop_jobs 2 3 4 5 6 7 || fail 'pressure fleet did not stop cleanly'
    printf 'FORGE_DISPOSABLE_ROLLING_PRESSURE_V1_PASS %s\n' "$run"
}
