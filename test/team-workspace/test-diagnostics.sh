#!/usr/bin/env bash
# Exercise the real runner's failure path with local, offline doubles.
set -euo pipefail
export LC_ALL=C
umask 077

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
root=$(mktemp -d "${TMPDIR:-/tmp}/forge-workspace-diagnostics.XXXXXXXX")
trap 'rm -rf -- "$root"' EXIT
trap 'exit 1' HUP INT TERM
root=$(cd -- "$root" && pwd -P)
tools="$root/tools with spaces"
mkdir -- "$tools"

cat >"$tools/uname" <<'MOCK'
#!/bin/sh
[ "$*" = '-s' ] || exit 2
printf '%s\n' Linux
MOCK
cat >"$tools/df" <<'MOCK'
#!/bin/sh
[ "$#" = 3 ] && [ "$1" = -Pk ] && [ "$2" = -- ] || exit 2
case "$3" in
    */forge-team-workspace.*)
        if [ "${MOCK_DF_FAILURE:-}" = 1 ]; then
            echo 'DF_PRIVATE_PATH=/private/device' >&2
            exit 1
        fi
        free=314159
        ;;
    *) free=2000000 ;;
esac
printf '%s\n' 'Filesystem 1024-blocks Used Available Capacity Mounted on'
printf 'fixture 3000000 1000000 %s 33%% /\n' "$free"
MOCK
cat >"$tools/cat" <<'MOCK'
#!/bin/sh
if [ "$#" = 1 ] && [ "$1" = /proc/sys/kernel/random/uuid ]; then
    echo 00000000-0000-4000-8000-000000000001
else
    exec /bin/cat "$@"
fi
MOCK
cat >"$tools/rustc" <<'MOCK'
#!/bin/sh
[ "$*" = '-vV' ] || exit 2
printf '%s\n' 'rustc 1.89.0' 'host: aarch64-unknown-linux-gnu'
MOCK
cat >"$tools/forge-service" <<'MOCK'
#!/bin/sh
[ "$#" = 3 ] && [ "$1" = explain ] && [ -f "$2" ] && [ "$2" = "$3" ]
MOCK
cat >"$tools/bazel-long" <<'MOCK'
#!/bin/sh
if [ "$*" = --version ]; then
    echo 'bazel 7.6.1'
    exit 0
fi
[ "$1" = --batch ] || exit 2
case "$0" in
    *bazel-long)
        # This valid error line lies outside the byte window, even though
        # fewer than eight more recent fragments will match.
        printf 'ERROR: OutOfMemoryError\n%09000d\n' 0
        printf 'error[E0425]: cc invocation contains PRIVATE_VALUE at /private/compiler\n'
        printf 'ERROR: No space left on device writing /private/artifacts'
        exit 42
        ;;
    *bazel-many)
        echo 'FATAL: Read-only file system'
        for _ in 1 2 3 4 5 6; do echo 'ERROR: Connection refused'; done
        echo 'ERROR: error[E0463] diagnostic at /private/toolchain'
        echo 'ERROR: Permission denied AUTH_TOKEN=PRIVATE_VALUE'
        exit 73
        ;;
    *)
        echo 'ERROR: AUTH_TOKEN=PRIVATE_VALUE /private/toolchain'
        exit 124
        ;;
esac
MOCK
cp -- "$tools/bazel-long" "$tools/bazel-many"
cp -- "$tools/bazel-long" "$tools/bazel-unknown"
if [[ $(uname -s) == Darwin ]]; then
    cat >"$tools/sha256sum" <<'MOCK'
#!/bin/sh
exec shasum -a 256 "$@"
MOCK
fi
chmod +x "$tools/"*

run() {
    local name=$1 managed=$2 bazel=$3 df_failure=$4 rc=0
    mkdir -- "$root/$name"
    (
        export PATH="$tools:/usr/bin:/bin" MOCK_DF_FAILURE="$df_failure"
        unset FORGE_WORKSPACE_MANAGED
        if [[ $managed == 1 ]]; then export FORGE_WORKSPACE_MANAGED=1; fi
        exec bash "$here/run.sh" --disposable-cache grpc://127.0.0.1:19000 \
            "$tools/$bazel" "$tools/rustc" "$tools/forge-service" "$root/$name"
    ) >"$root/$name/stdout" 2>"$root/$name/stderr" || rc=$?
    [[ $rc == 1 ]] || { echo "$name: expected runner exit 1, got $rc" >&2; exit 1; }
    evidence=$(sed -n 's/^Evidence directory //p' "$root/$name/stdout")
    [[ -s $evidence/cold.log && ! -e $evidence/warm.log ]]
    if grep -q 'PASS:' "$root/$name/stdout"; then
        echo "$name: failed build reported success" >&2
        exit 1
    fi
}

run standalone 0 bazel-long 0
printf 'workspace trial failed: cold Bazel build; inspect %s/cold.log\n' "$evidence" |
    diff -u - "$root/standalone/stderr"

heading='Bazel diagnostic tail (last 8192 log bytes, up to 8 recognized fragments):'
run clipped 1 bazel-long 0
grep -q 'OutOfMemoryError' "$evidence/cold.log"
printf '%s\n' 'workspace Bazel phase=cold exit=42 scratch_available_kib=314159' \
    "$heading" 'error[E0425]' 'No space left on device' 'workspace trial failed: cold Bazel build' |
    diff -u - "$root/clipped/stderr"

run capped 1 bazel-many 0
{
    printf '%s\n' 'workspace Bazel phase=cold exit=73 scratch_available_kib=314159' "$heading"
    for _ in 1 2 3 4 5 6; do echo 'Connection refused'; done
    printf '%s\n' 'error[E0463]' 'Permission denied' 'workspace trial failed: cold Bazel build'
} | diff -u - "$root/capped/stderr"

run unknown 1 bazel-unknown 1
printf '%s\n' 'workspace Bazel phase=cold exit=124 scratch_available_kib=unknown' \
    "$heading" 'No recognized Bazel diagnostics.' 'workspace trial failed: cold Bazel build' |
    diff -u - "$root/unknown/stderr"
echo FORGE_WORKSPACE_DIAGNOSTICS_PASS
