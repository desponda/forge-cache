#!/usr/bin/env bash
# The guest's relay exposes the two fixed edges on loopback.
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin
unset CDPATH

fail() { printf 'disposable Bazel client: %s\n' "$*" >&2; exit 1; }
[[ $# == 1 ]] || fail 'usage: client.sh seed|warm|down|return'
requested=$1
mode=${requested#live-}
live=0
case "$requested" in
    seed|warm|down|return) ;;
    live-seed|live-warm|live-down|live-return|live-middle|live-grown|live-carry|live-steady|live-middle-steady) live=1 ;;
    *) fail 'invalid mode' ;;
esac
cohort=base
case "$mode" in middle|carry|middle-steady) cohort=middle ;; esac
[[ $(uname -s) == Linux && ${BASH_VERSINFO[0]} -ge 4 ]] || fail 'requires Linux and Bash 4+'

scratch=/scratch tools=/tools
bazel=$tools/bazel forge=$tools/forge-service
run=$scratch/$mode workspace=$scratch/workspace
for dir in "$scratch" "$tools"; do
    [[ -d $dir && ! -L $dir ]] || fail "expected real directory $dir"
done
[[ -O $scratch && -w $scratch ]] || fail '/scratch must be owned and writable'
proof=$tools/refusal-proof
for file in "$bazel" "$forge" "$proof" "$tools/fixture.sh" "$tools/BUILD.bazel"; do
    [[ -f $file && ! -L $file ]] || fail "expected regular input $file"
done
[[ -x $bazel && -x $forge && -x $proof ]] || fail 'missing executable permissions in /tools'
source "$tools/fixture.sh"

live_build() {
    cat -- "$tools/BUILD.bazel"
    if (( live )); then
        cat <<'RULE'

genrule(
    name = "middle",
    srcs = ["middle-a.txt", "middle-b.txt"],
    outs = ["middle-a.bin", "middle-b.bin"],
    cmd = "cp $(location middle-a.txt) $(location middle-a.bin) && " +
          "cp $(location middle-b.txt) $(location middle-b.bin)",
)
RULE
    fi
}

mkdir -- "$run" || fail "mode $mode already used or cannot create its evidence directory"
if [[ $mode == seed ]]; then
    mkdir -- "$workspace" "$scratch"/{home,tmp,bazel}
    live_build >"$workspace/BUILD.bazel"
    write_fixture "$workspace"
    printf '%s\n' 'forge disposable Bazel v1 healthy-a 0' >"$workspace/healthy-a.txt"
    if (( live )); then
        printf '%s\n' 'forge disposable rolling middle 0' >"$workspace/middle-a.txt"
        printf '%s\n' 'forge disposable rolling middle 1' >"$workspace/middle-b.txt"
    fi
fi
for dir in "$workspace" "$scratch"/{home,tmp,bazel}; do
    [[ -d $dir && ! -L $dir && -O $dir ]] || fail "invalid persistent directory $dir"
done
for file in "$workspace/WORKSPACE" "$workspace/BUILD.bazel"; do
    [[ -f $file && ! -L $file ]] || fail "invalid workspace file $file"
done
[[ ! -s $workspace/WORKSPACE ]] && live_build | cmp -s -- - "$workspace/BUILD.bazel" ||
    fail 'workspace rule inputs changed'

# Reuse the original corpus helper with the one deliberate two-shard edit.
guest_outputs() {
    local slot size sha name
    while read -r slot size sha name; do
        case $name in
            affected-a) slot=0 ;;
            affected-b|healthy-b) slot=1 ;;
            healthy-a)
                slot=1
                sha=d9fbcac6baf32ce7ac397b3a613730d17b588e8cb3e44ed16098673d4804c0e9
                ;;
            *) return 1 ;;
        esac
        printf '%s %s %s %s\n' "$slot" "$size" "$sha" "$name"
    done < <(expected_outputs)
}
actions=2
targets=(//:affected //:healthy)
if [[ $cohort == middle ]]; then
    actions=1
    targets=(//:middle)
    cat >"$run/expected.outputs" <<'ROWS'
2 34 de09dd6d305f2be108c2cccd02dbc8c47188c8b577a6358ecdfceb7131d95f71 middle-a
2 34 5ef804ac9722389a77d24724c4998e4938790a3d5ac72f186eea60e6c0dc84ec middle-b
ROWS
else
    guest_outputs >"$run/expected.outputs"
fi
[[ $(wc -l <"$run/expected.outputs") -eq $((2*actions)) ]] || fail 'wrong number of fixture outputs'
while read -r slot size sha name; do
    [[ $cohort == middle ]] || ((16#${sha:0:2} % 2 == slot)) || fail "unexpected CAS placement for $name"
    check_bytes "$workspace/$name.txt" "$size" "$sha" || fail "fixture changed for $name"
done <"$run/expected.outputs"

clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$scratch/home" TMPDIR="$scratch/tmp")
timeout -k 2s 15s "${clean[@]}" "$bazel" --version >"$run/bazel-version" 2>&1
grep -Fxq 'bazel 7.6.1' "$run/bazel-version" || fail 'expected Bazel 7.6.1'
sha256sum -- "$forge" "$bazel" "$proof" "$tools/fixture.sh" "$tools/BUILD.bazel" >"$run/inputs.sha256"
reference=$scratch/seed/first.json
if [[ $cohort == middle ]]; then reference=$scratch/middle/first.json; fi
if [[ $mode != seed ]]; then
    [[ -d $scratch/seed && ! -L $scratch/seed ]] || fail 'missing real seed directory'
    for file in "$scratch/seed/result" "$scratch/seed/inputs.sha256"; do
        [[ -f $file && ! -L $file ]] || fail "missing seed evidence $file"
    done
    seed_receipt='BAZEL_BATCH mode=seed first=2,0 second=0,2'
    (( ! live )) || seed_receipt="$seed_receipt refused=0,0"
    grep -Fxq "$seed_receipt" "$scratch/seed/result" &&
        cmp -s -- "$scratch/seed/inputs.sha256" "$run/inputs.sha256" ||
        fail 'seed was unsuccessful or used different staged inputs'
fi
if [[ $mode != seed && $mode != middle ]]; then
    [[ -f $reference && ! -L $reference && $(wc -c <"$reference") -le 1048576 ]] || fail 'missing or oversized seed log'
fi
if [[ $mode == carry || $mode == middle-steady ]]; then
    grep -Fxq 'BAZEL_BATCH mode=middle first=1,0 second=0,1 refused=0,0' "$scratch/middle/result" ||
        fail 'missing successful intermediate seed'
fi

build() {
    local label=$1 port=$2 locals=$3 hits=$4 uploads=$5
    local base=$run/base-$1 log=$run/$1.log exec_log=$run/$1.json slot size sha name out
    local grep_status=0 affected_size affected_sha
    local -a grpc_log=()
    if [[ $mode == down ]]; then
        grpc_log=(--remote_grpc_log="$run/$label.grpc")
    fi
    [[ ! -e $base && ! -L $base ]] || fail "output base already exists: $base"
    (
        cd -- "$workspace"
        ulimit -Sf 262144
        timeout -k 5s 120s "${clean[@]}" "$bazel" --batch --ignore_all_rc_files \
            --host_jvm_args=-Xmx512m --output_user_root="$scratch/bazel" --output_base="$base" \
            build "${targets[@]}" --noenable_bzlmod --repository_disable_download \
            --jobs=2 --color=no --curses=no --noshow_progress --spawn_strategy=local \
            --experimental_convenience_symlinks=ignore \
            --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C \
            --remote_cache="grpc://127.0.0.1:$port" --remote_accept_cached \
            --noremote_local_fallback --remote_retries=0 "$uploads" --noexperimental_remote_cache_async \
            --noremote_cache_compression --remote_download_outputs=all \
            ${grpc_log[@]+"${grpc_log[@]}"} --execution_log_json_file="$exec_log"
    ) 2>&1 | head -c 1048577 >"$log" || fail "$mode $label Bazel build failed, see $log"
    [[ $(wc -c <"$log") -le 1048576 && -f $exec_log && ! -L $exec_log &&
        $(wc -c <"$exec_log") -le 1048576 ]] || fail "$mode $label missing or oversized evidence"
    if [[ $mode == down ]]; then
        read -r _ affected_size affected_sha _ <"$run/expected.outputs"
        reported_refusals=$("$proof" "$log" "$run/$label.grpc" "$affected_sha/$affected_size") ||
            fail "$label expected exact stopped-shard upload refusals"
    else
        grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)|java\.io\.IOException' "$log" >&2 || grep_status=$?
        [[ $grep_status == 1 ]] || fail "$label reported or obscured a cache/build error"
    fi

    # Search only the fresh base. Convenience symlinks are disabled.
    local -a outputs=("$base"/execroot/*/bazel-out/*-fastbuild/bin)
    [[ ${#outputs[@]} == 1 && -d ${outputs[0]} ]] || fail "$label missing unique output directory"
    out=$(realpath -e -- "${outputs[0]}")
    [[ $out == "$base/"* ]] || fail "$label outputs escaped their fresh base"
    while read -r slot size sha name; do
        check_bytes "$out/$name.bin" "$size" "$sha" || fail "$label output differed for $name"
        printf '%s\t%s\t%s\t%s.bin\n' "$slot" "$size" "$sha" "$name"
    done <"$run/expected.outputs" >"$run/$label.outputs.tsv"

    local report=$run/$label.explain
    timeout -k 2s 15s "${clean[@]}" "$forge" explain "$reference" "$exec_log" \
        >"$report" 2>"$report.stderr" || fail "$label action log did not decode"
    grep -Fxq "Records before/after: $actions/$actions | unkeyed: 0/0 | explicitly noncacheable: 0/0" "$report" &&
        grep -Fxq "Before outcomes | remote hits: 0 | disk hits: 0 | local executions: $actions | remote executions: 0 | unknown outcomes: 0" "$report" &&
        grep -Fxq "After outcomes | remote hits: $hits | disk hits: 0 | local executions: $locals | remote executions: 0 | unknown outcomes: 0" "$report" &&
        grep -Fxq "Keys matched: $actions | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: 0 | after only: 0" "$report" ||
        fail "$label action outcomes or identities differed"
    if (( live )) && [[ $mode == down ]]; then
        # The aggregate alone cannot distinguish the affected producer from
        # the healthy one. Match both of each producer's listed outputs.
        awk '
            index($0,"/affected-a.bin\"") && index($0,"/affected-b.bin\"") {
                affected++
                if ($0 !~ /→ \[runner=local, [^]]*logged cacheHit=(false|unknown)\]$/) bad=1
            }
            index($0,"/healthy-a.bin\"") && index($0,"/healthy-b.bin\"") {
                healthy++
                if ($0 !~ /→ \[runner=remote cache hit, [^]]*logged cacheHit=true\]$/) bad=1
            }
            END { exit !(affected==1 && healthy==1 && !bad) }
        ' "$report" || fail "$label did not rebuild only the affected action"
    fi

}

first_uploads=--noremote_upload_local_results
second_uploads=$first_uploads
case $mode in
    seed) first=2,0 second=0,2 first_uploads=--remote_upload_local_results ;;
    warm|return|grown|steady) first=0,2 second=0,2 ;;
    middle) first=1,0 second=0,1 first_uploads=--remote_upload_local_results ;;
    carry|middle-steady) first=0,1 second=0,1 ;;
    down) first=1,1 second=1,1 first_uploads=--remote_upload_local_results second_uploads=--remote_upload_local_results ;;
esac
reported_refusals=0
build first 19000 "${first%,*}" "${first#*,}" "$first_uploads"
first_refusals=$reported_refusals
reported_refusals=0
build second 19001 "${second%,*}" "${second#*,}" "$second_uploads"
sha256sum --check --status "$run/inputs.sha256" || fail 'staged inputs changed during the mode'
printf -v receipt 'BAZEL_BATCH mode=%s first=%s second=%s' "$mode" "$first" "$second"
(( ! live )) || receipt="$receipt refused=$first_refusals,$reported_refusals"
printf '%s\n' "$receipt" >"$run/result"
cat -- "$run/result"
