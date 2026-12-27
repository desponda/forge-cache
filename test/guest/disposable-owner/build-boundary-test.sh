#!/bin/bash
# Exercise workspace_build without running Bazel, Forge, or the owner drill.
set -euo pipefail
umask 077
export LC_ALL=C

die() {
    printf '%s\n' "$*" >&2
    exit 1
}

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
if [[ ${1-} == --case ]]; then
    run=$2
    export run fault=$4
    export PATH="$3:$PATH"
    if [[ $5 == on ]]; then
        export FORGE_BUILD_IO=1
    else
        unset FORGE_BUILD_IO
    fi
    bazel=$3/mock
    forge=$3/mock

    # workspace.sh uses the GNU forms of these commands. Use the shell's
    # physical-directory resolution and a byte count for the local fixture.
    realpath() {
        [[ $# == 3 && $1 == -e && $2 == -- ]] || die 'unexpected realpath arguments'
        (cd -P -- "$3" && pwd -P)
    }

    stat() {
        [[ $# == 4 && $1 == -c && $2 == %s && $3 == -- ]] || die 'unexpected stat arguments'
        local size
        size=$(wc -c <"$4")
        printf '%d\n' "$size"
    }

    build_io_sample() {
        [[ $# == 2 && $1 == warmup && ( $2 == before || $2 == after ) ]] ||
            die 'unexpected sample arguments'
        [[ $(cat "$run/project/variant") == warmup && ! -e $run/warmup.hashes ]] ||
            die 'sample ran outside the build boundary'
        printf 'sample %s %s\n' "$1" "$2" >>"$run/events"
        if [[ $fault == "$2" ]]; then
            printf 'injected %s sample failure\n' "$2" >&2
            return 73
        fi
    }

    source "$here/workspace.sh"
    workspace_prepare
    workspace_build warmup 19000 warmup 0
    # Reaching this point is the fixture's stand-in for eligibility to proceed
    # to the remaining build and recovery checks in run.sh.
    printf 'workspace returned\n' >>"$run/events"
    exit 0
fi

tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-build-boundary.XXXXXXXX")
trap 'rm -r -- "$tmp"' EXIT
tmp=$(cd -- "$tmp" && pwd -P)
mkdir -- "$tmp/bin"

# Keep the exact workspace pipeline but substitute the executable behind its
# timeout and env wrapper. No worker process or real cache is started.
cat >"$tmp/bin/timeout" <<'SH'
#!/bin/bash
set -euo pipefail
[[ $1 == -k && $4 == env && $5 == -i && $7 == LC_ALL=C ]]
shift 7
while [[ $1 == HOME=* || $1 == TMPDIR=* ]]; do shift; done
exec "$@"
SH
cat >"$tmp/bin/mock" <<'SH'
#!/bin/bash
set -euo pipefail
case $1 in
    --ignore_all_rc_files)
        printf 'bazel\n' >>"$run/events"
        if [[ $fault == bazel ]]; then
            printf 'injected Bazel exit\n'
            exit 19
        fi
        base= log=
        for arg; do
            case $arg in
                --output_base=*) base=${arg#*=} ;;
                --execution_log_json_file=*) log=${arg#*=} ;;
            esac
        done
        [[ $base == "$run/warmup.bazel-base" && $log == "$run/warmup.json" ]]
        bin=$base/execroot/fixture/bazel-out/k8-fastbuild/bin
        mkdir -p -- "$bin"
        ln -s -- "$bin" bazel-bin
        if [[ $fault == artifact ]]; then
            printf 'wrong!\n' >"$bin/artifact.bin"
        else
            printf 'warmup\n' >"$bin/artifact.bin"
        fi
        printf '{}\n' >"$log"
        printf 'mock build returned\n'
        ;;
    explain)
        printf 'explain\n' >>"$run/events"
        [[ $# == 3 && $2 == "$run/warmup.json" && $3 == "$run/warmup.json" ]]
        printf '%s\n' \
            'Records before/after: 1/1 | unkeyed: 0/0 | explicitly noncacheable: 0/0' \
            'After outcomes | remote hits: 0 | disk hits: 0 | local executions: 1 | remote executions: 0 | unknown outcomes: 0'
        ;;
    *) exit 125 ;;
esac
SH
chmod 700 "$tmp/bin/timeout" "$tmp/bin/mock"

check_case() {
    local name=$1 mode=$2 fault=$3 expected_status=$4 diagnostic=$5
    local state=$tmp/$name status=0
    shift 5
    mkdir -- "$state"
    : >"$state/events"
    bash "$here/build-boundary-test.sh" --case "$state" "$tmp/bin" "$fault" "$mode" \
        >"$state/stdout" 2>"$state/stderr" || status=$?
    if [[ $expected_status == success ]]; then
        [[ $status == 0 && -s $state/warmup.hashes && -s $state/warmup.explain ]] ||
            die "$name failed: $(cat "$state/stderr")"
    else
        [[ $status != 0 ]] || die "$name unexpectedly returned success"
        grep -Fq -- "$diagnostic" "$state/stderr" ||
            die "$name failed for a different reason: $(cat "$state/stderr")"
        [[ ! -e $state/warmup.explain ]] || die "$name reached outcome verification"
    fi
    printf '%s\n' "$@" >"$state/expected"
    diff -u "$state/expected" "$state/events"
    if [[ -e $state/build-io.tsv ]] ||
        grep -q 'FORGE_DISPOSABLE_OWNER_PASS' "$state/stdout" "$state/stderr"; then
        die "$name emitted the full-drill receipt"
    fi
}

check_case disabled off none success '' bazel explain 'workspace returned'
check_case disabled-error off bazel failure 'Bazel build or transcript capture failed' bazel
check_case enabled on none success '' 'sample warmup before' bazel 'sample warmup after' explain 'workspace returned'
check_case bazel-error on bazel failure 'Bazel build or transcript capture failed' 'sample warmup before' bazel
check_case before-error on before failure 'injected before sample failure' 'sample warmup before'
check_case after-error on after failure 'injected after sample failure' 'sample warmup before' bazel 'sample warmup after'
check_case artifact-error on artifact failure 'wrong warmup bytes' 'sample warmup before' bazel 'sample warmup after'
printf 'disposable owner workspace build boundaries passed\n'
