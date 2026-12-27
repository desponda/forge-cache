#!/bin/bash
# Exercise workspace_build with mock Bazel and optional real Forge explain.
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
    export run fault=$4 real_forge=${6-}
    if [[ -n $real_forge ]]; then
        real_timeout=$(command -v timeout) || die 'CLI fixture requires GNU timeout'
        export real_timeout
    fi
    export PATH="$3:$PATH"
    if [[ $5 == on ]]; then
        export FORGE_BUILD_IO=1
    else
        unset FORGE_BUILD_IO
    fi
    bazel=$3/mock
    forge=${real_forge:-$3/mock}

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

    if [[ -n $real_forge ]]; then
        workspace_build warm-hit 19001 warmup 1
        if workspace_build wrong-action 19001 warmup 1 2>"$run/wrong-action.err"; then
            die 'accepted a remote hit with a different action digest'
        fi
        grep -Fxq 'wrong-action lacks exactly one matched action identity from warmup' \
            "$run/wrong-action.err" || die "wrong-action failed elsewhere: $(cat "$run/wrong-action.err")"
        cmp "$run/warm-hit.hashes" "$run/wrong-action.hashes"
        cmp <(grep '^After outcomes |' "$run/warm-hit.explain") \
            <(grep '^After outcomes |' "$run/wrong-action.explain")
        [[ $(grep '^Action identities matched:' "$run/wrong-action.explain") == 'Action identities matched: 0' ]] ||
            die 'expected zero exact action identities for the changed digest'
    fi
    exit 0
fi

(( $# <= 1 )) || die 'usage: build-boundary-test.sh [/absolute/path/to/forge-service]'
if (( $# == 1 )); then
    [[ $1 == /* && -f $1 && -x $1 ]] || die 'expected an absolute, executable Forge binary path'
fi

tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-build-boundary.XXXXXXXX")
trap 'rm -r -- "$tmp"' EXIT
tmp=$(cd -- "$tmp" && pwd -P)
mkdir -- "$tmp/bin"

# Keep the mock's fixture environment. Use the real timeout and clean
# environment for explain when testing the supplied binary.
cat >"$tmp/bin/timeout" <<'SH'
#!/bin/bash
set -euo pipefail
[[ $1 == -k && $4 == env && $5 == -i && $7 == LC_ALL=C ]]
if [[ -n $real_forge && $8 == "$real_forge" ]]; then
    exec "$real_timeout" "$@"
fi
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
        phase=${base##*/}
        phase=${phase%.bazel-base}
        [[ $base == "$run/$phase.bazel-base" && $log == "$run/$phase.json" ]]
        [[ $phase == warmup || ( -n $real_forge && ( $phase == warm-hit || $phase == wrong-action ) ) ]]
        bin=$base/execroot/fixture/bazel-out/k8-fastbuild/bin
        mkdir -p -- "$bin"
        ln -sfn -- "$bin" bazel-bin
        if [[ $fault == artifact ]]; then
            printf 'wrong!\n' >"$bin/artifact.bin"
        else
            printf 'warmup\n' >"$bin/artifact.bin"
        fi
        if [[ -n $real_forge ]]; then
            # Only the changed-action case differs from warm-hit in the JSON.
            id=17 hit=false runner=processwrapper-sandbox
            if [[ $phase != warmup ]]; then
                hit=true runner='remote cache hit'
            fi
            if [[ $phase == wrong-action ]]; then id=18; fi
            output=bazel-out/k8-fastbuild/bin/artifact.bin
            file_hash=$(sha256sum <"$bin/artifact.bin")
            cat >"$log" <<JSON
{
  "targetLabel": "//:fixture",
  "mnemonic": "Genrule",
  "listedOutputs": ["$output"],
  "actualOutputs": [{"path":"$output","digest":{"hash":"${file_hash%% *}","sizeBytes":"7","hashFunctionName":"SHA-256"}}],
  "digest": {"hash":"$(printf '%064x' "$id")","sizeBytes":"148","hashFunctionName":"SHA256"},
  "cacheable": true,
  "cacheHit": $hit,
  "runner": "$runner"
}
JSON
        else
            printf '{}\n' >"$log"
        fi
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
if (( $# == 1 )); then
    mkdir -- "$tmp/cli"
    bash "$here/build-boundary-test.sh" --case "$tmp/cli" "$tmp/bin" none off "$1"
    printf 'disposable owner explain action identity fixture passed\n'
fi
printf 'disposable owner workspace build boundaries passed\n'
