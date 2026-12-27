# Shared evidence checks for the migration runner and its offline test.

bounded() {
    local sized
    [[ -f $1 && ! -L $1 ]] &&
        sized=$(wc -c <"$1") &&
        [[ $sized -le $2 ]] || fail "missing, linked, unreadable, or oversized ${1##*/}"
}

workspace_inputs() (
    local path
    local -a inputs=(
        WORKSPACE BUILD.bazel onboard.bzl capacity.rs cutover_oracle.rs disk-deltas.rs
        disk-deltas/builds.rs disk-deltas/saved.rs
        run-id toolchain.receipt fixtures/before.stat fixtures/after.stat
    )
    [[ -d $1 && ! -L $1 ]] && cd -- "$1" || fail 'missing or linked staged workspace'
    [[ -d fixtures && ! -L fixtures ]] || fail 'missing or linked fixture directory'
    [[ -d disk-deltas && ! -L disk-deltas ]] || fail 'missing or linked disk-deltas directory'
    for path in "${inputs[@]}"; do
        bounded "$path" $((1024 * 1024))
    done
    sha256sum -- "${inputs[@]}"
)

check_workspace_inputs() {
    bounded "$2" 4096
    workspace_inputs "$1" | cmp -s - "$2" || fail 'staged workspace inputs differ from the reference'
}

outputs() (
    local name=$1 bin path hash
    shift
    cd -- "$work/workspace" || fail "$name: cannot open staged workspace"
    bin=$(realpath -- bazel-bin) && [[ -d $bin ]] || fail "$name: no materialized output directory"
    [[ $bin == "$work/base-$name/"* ]] || fail "$name: stale output base"
    path=${bin#"$work/base-$name/"}
    [[ $path =~ ^execroot/[a-zA-Z0-9_+-]+/bazel-out/[a-zA-Z0-9_+-]+-fastbuild/bin$ ]] ||
        fail "$name: unexpected output directory"
    cd -- "$bin" || fail "$name: cannot open the phase output directory"
    for path in "$@"; do
        bounded "$path" $((8 * 1024 * 1024))
        hash=$(sha256sum -- "./$path") || fail "$name: cannot hash $path"
        grep -Fxq -- "$hash" "$evidence/warm.hashes" || fail "$name: wrong bytes for $path"
        printf '%s\n' "$hash"
    done
)

check_action_identity_count() {
    local report=$1 expected="Action identities matched: $2"
    # Compare all lines with this label so a duplicate cannot satisfy the check.
    [[ $(grep '^Action identities matched:' "$report") == "$expected" ]] ||
        fail "${report##*/}: expected exactly one $expected"
}

check_build_report() {
    local report=$1 hits=$2 local_builds=$3 records=$(( $2 + $3 ))
    grep -Fxq "After outcomes | remote hits: $hits | disk hits: 0 | local executions: $local_builds | remote executions: 0 | unknown outcomes: 0" "$report" ||
        fail "${report##*/}: incorrect remote/local outcomes"
    grep -Fxq "Records before/after: 13/$records | unkeyed: 0/0 | explicitly noncacheable: 0/0" "$report" ||
        fail "${report##*/}: unexpected log coverage"
    grep -Fxq "Keys matched: $records | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: $((13 - records)) | after only: 0" "$report" ||
        fail "${report##*/}: action inputs differ from reference"
    check_action_identity_count "$report" "$records"
}

check_canary_hit_roster() {
    local report=$1 hits expected
    # Compare the exact target, mnemonic and Bazel output path. The
    # preceding explain coverage check establishes matched input identities.
    grep -Fxq 'Detail rows omitted: 0' "$report" || fail 'canary details truncated'
    hits=$(sed -nE 's/^"\/\/:capacity" "(Onboard[[:alpha:]]+)" outputs "bazel-out\/[a-zA-Z0-9_+-]+-fastbuild\/bin\/(capacity\.[a-z.]+)": no differences in comparable action fields \| \[[^]]+\] → \[runner=remote cache hit, cacheable=yes, logged cacheHit=true\]$/\1 \2/p' \
        "$report" | sort)
    expected=$(printf '%s\n' 'OnboardCompile capacity.bin' 'OnboardCompileTests capacity.tests.bin' \
        'OnboardTest capacity.tests.ok' 'OnboardReport capacity.report' | sort)
    [[ $hits == "$expected" ]] || fail 'canary hits differ from the four seeded actions'
}

group_live() { kill -0 -- "$1" 2>/dev/null || kill -0 -- "-$1" 2>/dev/null; }

run_stage() {
    # Keep all workloads in a group that the exit trap can stop while
    # this shell is waiting for an asynchronous child.
    set -m
    ( set +m; "$@" ) &
    stage_pid=$!
    set +m
    stage_exit=0
    wait "$stage_pid" || stage_exit=$?
    group_live "$stage_pid" && fail 'stage left a live process group'
    stage_pid=
}


capture_build() {
    local statuses
    set +e
    ( "$@" ) 2>&1 | head -c $((1024 * 1024 + 1))
    statuses=("${PIPESTATUS[@]}")
    ((statuses[1] == 0)) || exit 125
    exit "${statuses[0]}"
}
