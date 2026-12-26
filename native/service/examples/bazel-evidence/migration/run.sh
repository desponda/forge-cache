#!/bin/bash
# Run in an isolated Linux guest with pre-staged trusted native executables.
set -euo pipefail
set +m
umask 077
export LC_ALL=C
unset CDPATH

die() { printf 'Bazel migration guest: %s\n' "$*" >&2; exit 1; }
[[ $# == 4 ]] || die "usage: $0 ABS_FORGE_SERVICE ABS_BAZEL_EVIDENCE ABS_BAZEL ABS_EVIDENCE_PARENT"
[[ $(uname -s) == Linux && -r /proc/self/stat ]] || die 'expected Linux with procfs'
for file in "$1" "$2" "$3"; do
    [[ $file == /* && -f $file && -x $file ]] || die 'expected absolute executable paths'
done
[[ $4 == /* && -d $4 && -O $4 && ! -L $4 ]] || die 'expected an owned real evidence parent'
service=$(realpath -e -- "$1")
migration=$(realpath -e -- "$2")
bazel=$(realpath -e -- "$3")
magic=$(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]')
[[ $magic == 7f454c46 ]] && grep -aFq 'A-server.jar' "$bazel" ||
    die 'expected standalone Linux Bazel'
parent=$(realpath -e -- "$4")
free=$(df -Pk -- "$parent" | awk 'END {print $4}')
[[ $free =~ ^[0-9]+$ ]] && ((free >= 2097152)) || die 'need 2 GiB free for the workload'
run=$(mktemp -d "$parent/forge-migration.XXXXXXXX")
declare -A owner_pid
phase=setup
mismatch_control=null
original_unchanged=null
printf '%s\n' '{"kind":"plan","planned_build_phases":4,"planned_controls":1,"schema":"forge-bazel-migration-guest-v1"}' \
    >"$run/fixture.jsonl"

signal_owner() { kill "-$1" -- "-$2" 2>/dev/null || kill "-$1" -- "$2" 2>/dev/null || :; }
owner_live() { kill -0 -- "$1" 2>/dev/null || kill -0 -- "-$1" 2>/dev/null; }

cleanup() {
    local rc=$? pid deadline
    trap - EXIT
    trap '' HUP INT TERM
    for pid in "${owner_pid[@]}"; do signal_owner TERM "$pid"; done
    deadline=$((SECONDS + 15))
    for pid in "${owner_pid[@]}"; do
        while owner_live "$pid" && ((SECONDS < deadline)); do sleep .1; done
        if owner_live "$pid"; then
            rc=1
            signal_owner KILL "$pid"
            local reap=$((SECONDS + 3))
            while owner_live "$pid" && ((SECONDS < reap)); do sleep .1; done
        fi
        if owner_live "$pid"; then
            printf 'Owner process group did not exit.\n' >&2
        else
            wait "$pid" || :
        fi
    done
    local outcome=failed
    if ((rc == 0)); then outcome=pass; fi
    printf '{"kind":"terminal","outcome":"%s","mismatch_control":%s,"original_store_unchanged":%s}\n' \
        "$outcome" "$mismatch_control" "$original_unchanged" >>"$run/fixture.jsonl" || rc=1
    if ((rc)); then
        printf 'Failed during %s.\n' "$phase" >&2
    else
        printf '%s\n' FORGE_BAZEL_MIGRATION_PASS
    fi
    printf 'Migration evidence retained in %s\n' "$run"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 143' TERM HUP
trap 'exit 130' INT

mkdir "$run"/{home,tmp,workspace,previous,destination}
env_clean=(env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$run/home" TMPDIR="$run/tmp")
[[ $(timeout -k 2s 20s "${env_clean[@]}" "$bazel" --version) == 'bazel 7.6.1' ]] ||
    die 'expected Bazel 7.6.1'

start_owner() {
    local slot=$1 tag=$2 port=$3 prior=$4 ready deadline=$((SECONDS + 20))
    : >"$run/$tag.stdout"
    # RLIMIT_FSIZE also covers the owner's database. Its initial index
    # extends beyond 2 MiB even for the smallest fixture writes.
    (ulimit -f 65536; exec setsid "${env_clean[@]}" TOKIO_WORKER_THREADS=2 \
        FORGE_MAX_BYTES=16777216 FORGE_MAX_OBJECTS=128 FORGE_MAX_PARTS=512 \
        FORGE_REQUIRE_EXISTING_STORE="$prior" "$service" "$run/$slot" "$port") \
        >"$run/$tag.stdout" 2>"$run/$tag.stderr" &
    owner_pid[$slot]=$!
    until IFS= read -r ready <"$run/$tag.stdout"; do
        kill -0 -- "${owner_pid[$slot]}" 2>/dev/null && ((SECONDS < deadline)) ||
            die "$tag did not become ready"
        sleep .05
    done
    [[ $ready =~ ^127\.0\.0\.1:([1-9][0-9]{0,4})$ ]] || die "$tag emitted unexpected readiness"
    ready_port=${BASH_REMATCH[1]}
    ((ready_port <= 65535 && (port == 0 || ready_port == port))) || die "$tag opened the wrong port"
}
stop_owner() {
    local slot=$1 pid=${owner_pid[$1]} deadline=$((SECONDS + 20))
    kill -0 -- "$pid" 2>/dev/null || die "$slot exited before shutdown"
    signal_owner TERM "$pid"
    while owner_live "$pid"; do
        ((SECONDS < deadline)) || die "$slot did not stop cleanly"
        sleep .1
    done
    unset 'owner_pid[$slot]'
    wait "$pid" || die "$slot exited unsuccessfully"
}
snapshot() (
    cd "$run/$1"
    timeout -k 2s 30s sha256sum -- payload.v1.seg index.v1.redb
)
live_stat() (
    cd "$run/previous"
    # Exclude atime, which can legitimately change on a read.
    stat -c '%n %d:%i %s %y %z' -- payload.v1.seg index.v1.redb
)

printf 'workspace(name = "migration_fixture")\n' >"$run/workspace/WORKSPACE"
cat >"$run/workspace/BUILD.bazel" <<'BUILD'
genrule(
    name = "prepare",
    srcs = ["heading.txt", "body.txt"],
    outs = ["prepared.txt"],
    cmd = "cat $(location heading.txt) $(location body.txt) > \"$@\"",
)
genrule(
    name = "bundle",
    srcs = [":prepared.txt"],
    outs = ["bundle.txt", "bundle.count"],
    cmd = """
        in="$(location :prepared.txt)"
        (printf 'Bundle manifest\n'; cat "$$in") > "$(@D)/bundle.txt"
        wc -c < "$(@D)/bundle.txt" | tr -d '[:space:]' > "$(@D)/bundle.count"
    """,
)
genrule(
    name = "drift",
    outs = ["drift.txt"],
    tools = [":drift-tool.sh"],
    tags = ["no-sandbox"],
    cmd = "$(execpath :drift-tool.sh) \"$@\"",
)
BUILD
printf '%s\n' 'build --remote_cache=grpc://127.0.0.1:1 --remote_upload_local_results=false' \
    >"$run/workspace/.bazelrc"
printf '%s\n' 'Resource: tables.csv' >"$run/workspace/heading.txt"
printf '%s\n' 'rows=3' 'classification=public-fixture' >"$run/workspace/body.txt"
printf '%s\n' 'Bundle manifest' 'Resource: tables.csv' 'rows=3' 'classification=public-fixture' \
    >"$run/expected.bundle"
wc -c <"$run/expected.bundle" | tr -d '[:space:]' >"$run/expected.count"
printf 'old controlled output\n' >"$run/drift.input"
# Deliberately undeclared input, only for the red case. Its path stays the
# same, so the original action can still hit after the file bytes change.
printf '#!/bin/bash\nexec /bin/cat %q >"$1"\n' "$run/drift.input" >"$run/workspace/drift-tool.sh"
chmod 700 "$run/workspace/drift-tool.sh"

build_fixture() (
    local label=$1 address=$2 accept=$3 upload=$4 scan=0
    shift 4
    cd "$run/workspace" || die 'could not enter the workspace'
    ulimit -f 262144 || die 'could not bound Bazel file sizes'
    timeout -k 3s 120s "${env_clean[@]}" "$bazel" --ignore_all_rc_files --batch \
        --host_jvm_args=-Xmx512m --output_user_root="$run/bazel-bootstrap" --output_base="$run/$label" \
        build --noenable_bzlmod --repository_disable_download --jobs=1 --color=no --noshow_progress \
        --remote_cache="$address" --remote_instance_name= --remote_executor= --disk_cache= \
        "$accept" "$upload" --noremote_cache_compression \
        --noexperimental_remote_cache_async --remote_download_outputs=all \
        --experimental_convenience_symlinks=normal --symlink_prefix=bazel- \
        --execution_log_json_file="$run/$label.json" "$@" >"$run/$label.log" 2>&1 ||
        die "$label build failed"
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)' "$run/$label.log" || scan=$?
    [[ $scan == 1 ]] || die "$label reported a cache or build error"
    local out
    out=$(realpath -e -- bazel-bin) || die "$label did not materialize a Bazel output link"
    [[ $out == "$run/$label/"* ]] || die "$label used the wrong output base"
    printf '%s\n' "$out"
)

phase=source-seed
start_owner previous previous-seed 0 0
previous_port=$ready_port
previous="grpc://127.0.0.1:$previous_port"
out=$(build_fixture source-build "$previous" --noremote_accept_cached --remote_upload_local_results //:bundle //:drift)
cmp "$run/expected.bundle" "$out/bundle.txt"
cmp "$run/expected.count" "$out/bundle.count"
cmp "$run/drift.input" "$out/drift.txt"
stop_owner previous
snapshot previous >"$run/original-before.sha256"

phase=migration
start_owner previous previous-strict "$previous_port" 1
start_owner destination destination-fresh 0 0
((ready_port != previous_port)) || die 'owner port collision'
destination="grpc://127.0.0.1:$ready_port"
live_stat >"$run/original-before.stat"
snapshot previous >"$run/original-live-before.sha256"

(ulimit -f 262144; timeout -k 15s 720s "${env_clean[@]}" "$migration" migrate \
    --evidence "$run/migration.jsonl" "$bazel" "$run/workspace" "$previous" "$destination" //:bundle bundle.txt bundle.count) \
    >"$run/migration.json" 2>"$run/migration.err"
bundle_hash=$(sha256sum <"$run/expected.bundle")
count_hash=$(sha256sum <"$run/expected.count")
printf '{"outputs":[{"sha256":"%s","size":"%s"},{"sha256":"%s","size":"%s"}],"phases":[{"local_executions":0,"phase":"previous","remote_hits":2},{"local_executions":2,"phase":"seed","remote_hits":0},{"local_executions":0,"phase":"warm","remote_hits":2},{"local_executions":0,"phase":"rollback","remote_hits":2}],"schema":"forge-bazel-migrate-v1"}\n' \
    "${bundle_hash%% *}" "$(stat -c %s -- "$run/expected.bundle")" \
    "${count_hash%% *}" "$(stat -c %s -- "$run/expected.count")" >"$run/expected-migration.json"
cmp "$run/expected-migration.json" "$run/migration.json" ||
    die 'migration outcome counts or exact output receipts differed from the fixture'
{
    printf '%s\n' '{"kind":"plan","planned_build_phases":4,"schema":"forge-bazel-migration-evidence-v1","selected_outputs":2}'
    for step in previous seed warm rollback; do
        remote=2 local_runs=0
        if [[ $step == seed ]]; then remote=0 local_runs=2; fi
        printf '{"kind":"phase_start","phase":"%s"}\n' "$step"
        printf '{"kind":"build_exit","outcome":"success","phase":"%s"}\n' "$step"
        printf '{"kind":"phase_result","local_executions":%s,"outcome":"verified","phase":"%s","remote_hits":%s,"stage":null,"verified_outputs":2}\n' \
            "$local_runs" "$step" "$remote"
    done
    printf '%s\n' '{"kind":"terminal","outcome":"pass"}'
} >"$run/expected-migration.jsonl"
cmp "$run/expected-migration.jsonl" "$run/migration.jsonl" ||
    die 'migration progress evidence differed from the fixture'

phase=nonidentical-output
control_failed() {
    mismatch_control=false
    die "$1"
}
printf 'different controlled output\n' >"$run/drift.input"
rc=0
(ulimit -f 262144; timeout -k 15s 720s "${env_clean[@]}" "$migration" migrate \
    --evidence "$run/drift.jsonl" "$bazel" "$run/workspace" "$previous" "$destination" //:drift drift.txt) \
    >"$run/drift.json" 2>"$run/drift.err" || rc=$?
[[ $rc == 1 && ! -s $run/drift.json ]] &&
    grep -Fxq 'bazel-evidence: seed: action identities or selected file bytes differ from the previous cache' "$run/drift.err" ||
    control_failed 'expected a destination seed refusal for the different generated bytes'
cat >"$run/expected-drift.jsonl" <<'JSONL'
{"kind":"plan","planned_build_phases":4,"schema":"forge-bazel-migration-evidence-v1","selected_outputs":1}
{"kind":"phase_start","phase":"previous"}
{"kind":"build_exit","outcome":"success","phase":"previous"}
{"kind":"phase_result","local_executions":0,"outcome":"verified","phase":"previous","remote_hits":1,"stage":null,"verified_outputs":1}
{"kind":"phase_start","phase":"seed"}
{"kind":"build_exit","outcome":"success","phase":"seed"}
{"kind":"phase_result","local_executions":1,"outcome":"failed","phase":"seed","remote_hits":0,"stage":"compare","verified_outputs":1}
{"kind":"terminal","outcome":"failed"}
JSONL
cmp "$run/expected-drift.jsonl" "$run/drift.jsonl" ||
    control_failed 'mismatch evidence did not distinguish a successful seed build from failed verification'
out=$(build_fixture drift-readback "$destination" --remote_accept_cached --noremote_upload_local_results //:drift)
cmp "$run/drift.input" "$out/drift.txt" || control_failed 'destination served different mismatch-control bytes'
timeout -k 2s 10s "${env_clean[@]}" "$service" explain "$run/source-build.json" \
    "$run/drift-readback.json" >"$run/drift-readback.explain"
grep -Fxq 'After outcomes | remote hits: 1 | disk hits: 0 | local executions: 0 | remote executions: 0 | unknown outcomes: 0' \
    "$run/drift-readback.explain" || control_failed 'destination mismatch readback did not produce a remote hit'
mismatch_control=true

phase=shutdown
live_stat >"$run/original-after.stat"
snapshot previous >"$run/original-live-after.sha256"
same_original() {
    local rc=0
    cmp "$1" "$2" || rc=$?
    if ((rc == 1)); then original_unchanged=false; fi
    ((rc == 0)) || die "$3"
}
same_original "$run/original-live-before.sha256" "$run/original-live-after.sha256" \
    'original store bytes changed while the read-only phases ran'
same_original "$run/original-before.stat" "$run/original-after.stat" \
    'original store files changed while the read-only phases ran'
stop_owner destination
stop_owner previous
snapshot previous >"$run/original-after.sha256"
# Clean redb closes can rewrite the allocator tracker and header. Its
# no-mutation check above compares two idle snapshots in the same process.
head -n 1 "$run/original-before.sha256" >"$run/original-before-payload.sha256"
head -n 1 "$run/original-after.sha256" >"$run/original-after-payload.sha256"
same_original "$run/original-before-payload.sha256" "$run/original-after-payload.sha256" \
    'original payload bytes changed between clean stops'
original_unchanged=true
cat "$run/migration.json"
printf '%s\n' 'Verified destination seed mismatch refusal, exact restored outputs and unchanged original store files.'
