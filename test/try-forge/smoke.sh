#!/bin/sh
# Default checks use local doubles. Real Bazel coverage is opt-in.
set -eu
repo=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd -P)
. "$repo/test/try-forge/project.sh"
case "$#:${1-}" in
    0:) ;;
    2:--real-quickstart) real_project_quickstart "$2"; exit ;;
    *) printf 'Usage: sh test/try-forge/smoke.sh [--real-quickstart /absolute/path/to/bazel]\n' >&2; exit 2 ;;
esac
root=$(mktemp -d "${TMPDIR:-/tmp}/forge-launcher.XXXXXXXX")
launch_pid=
cleanup() {
    if [ -n "$launch_pid" ]; then
        kill -TERM "$launch_pid" 2>/dev/null || :
        wait "$launch_pid" 2>/dev/null || :
    fi
    rm -rf "$root"
}
trap cleanup 0
trap 'exit 1' HUP INT TERM
root=$(realpath -- "$root")
checkout="$root/checkout with spaces"
caller="$root/caller with spaces"
tools="$root/tools with spaces"
mkdir -p "$checkout/native/service" "$caller" "$tools"
cp "$repo/try-forge" "$checkout/try-forge"
touch "$checkout/native/service/Cargo.toml" "$checkout/native/service/Cargo.lock"
cd "$caller"

export MOCK_CHECKOUT="$checkout" MOCK_DRIVER="$root/driver" TMPDIR="$root"
export CARGO_NET_OFFLINE=true BAZELRC="$root/personal.bazelrc" FORGE_STORE="$root/personal-store"
export MOCK_SYSROOT="$root/toolchain with spaces" RUSTUP_TOOLCHAIN=fixture
export PATH="$tools:/usr/bin:/bin"
unset BAZEL CARGO_TARGET_DIR
cat >"$tools/uname" <<'MOCK'
#!/bin/sh
printf '%s\n' "${MOCK_OS:-Linux}"
MOCK
cat >"$tools/rustc" <<'MOCK'
#!/bin/sh
set -eu
[ "$PWD" = "$MOCK_CHECKOUT" ]
case "$#:${1-}:${2-}" in
    1:-vV:)
        [ "${MOCK_RUSTC_EXIT:-0}" = 0 ] || exit "$MOCK_RUSTC_EXIT"
        printf 'rustc 1.89.0\nhost: aarch64-unknown-linux-gnu\n'
        ;;
    2:--print:sysroot)
        [ "${MOCK_SYSROOT_EXIT:-0}" = 0 ] || exit "$MOCK_SYSROOT_EXIT"
        printf '%s\n' "$MOCK_SYSROOT"
        ;;
    *) exit 1 ;;
esac
MOCK
cat >"$tools/cargo" <<'MOCK'
#!/bin/sh
set -eu
[ "$PWD" = "$MOCK_CHECKOUT" ]
[ "$CARGO_NET_OFFLINE" = true ]
[ -d "$TMPDIR" ]
printf '%s\n' "$@" >"$MOCK_CHECKOUT/cargo.args"
[ "${MOCK_CARGO_EXIT:-0}" = 0 ] || exit "$MOCK_CARGO_EXIT"
for target do :; done
release=$target/aarch64-unknown-linux-gnu/release
mkdir -p "$release"
cat >"$release/forge-service" <<SERVICE
#!/bin/sh
set -eu
[ "\$PATH" = /usr/bin:/bin ] && [ "\$LC_ALL" = C ]
[ -d "\$TMPDIR" ]
case \$TMPDIR in /*) ;; *) exit 1 ;; esac
[ "\$FORGE_CLUSTER_DASHBOARD" = 1 ]
[ "\$FORGE_INVENTORY_PORT" = 0 ]
[ "\$FORGE_MIRROR_ACKS" = 2 ]
[ "\$FORGE_FRONTEND_RAM_BYTES" = 33554432 ]
[ "\$FORGE_FRONTEND_RAM_ADMISSION" = second-hit ]
case \$FORGE_REQUIRE_EXISTING_STORE:\$FORGE_LOCAL_CREATE_NEW in
    0:1) mkdir -m 700 -- "\$2" ;;
    1:0) [ -d "\$2" ] ;;
    *) exit 1 ;;
esac
case \${FORGE_CLUSTER_SPOOL_DIR+x} in
    x)
        [ -n "\$FORGE_CLUSTER_SPOOL_DIR" ]
        case \$FORGE_CLUSTER_SPOOL_DIR in /*) ;; *) exit 1 ;; esac
        [ -d "\$FORGE_CLUSTER_SPOOL_DIR" ] && [ ! -L "\$FORGE_CLUSTER_SPOOL_DIR" ]
        [ "\$(realpath -- "\$FORGE_CLUSTER_SPOOL_DIR")" != "\$(realpath -- "\$2")" ]
        ;;
    '') ;;
    *) exit 1 ;;
esac
[ -z "\${HOME+x}\${BAZEL+x}\${BAZELRC+x}\${FORGE_STORE+x}\${CARGO_NET_OFFLINE+x}\${RUSTUP_TOOLCHAIN+x}\${CARGO_TARGET_DIR+x}\${MOCK_SYSROOT+x}" ]
printf '%s\\n' "\$@" >'$MOCK_CHECKOUT/service.args'
printf '%s\\n' \
    "PATH=\$PATH" "LC_ALL=\$LC_ALL" "TMPDIR=\$TMPDIR" \
    "FORGE_CLUSTER_DASHBOARD=\$FORGE_CLUSTER_DASHBOARD" \
    "FORGE_INVENTORY_PORT=\$FORGE_INVENTORY_PORT" \
    "FORGE_MIRROR_ACKS=\$FORGE_MIRROR_ACKS" \
    "FORGE_FRONTEND_RAM_BYTES=\$FORGE_FRONTEND_RAM_BYTES" \
    "FORGE_FRONTEND_RAM_ADMISSION=\$FORGE_FRONTEND_RAM_ADMISSION" \
    "FORGE_REQUIRE_EXISTING_STORE=\$FORGE_REQUIRE_EXISTING_STORE" \
    "FORGE_LOCAL_CREATE_NEW=\$FORGE_LOCAL_CREATE_NEW" \
    "FORGE_CLUSTER_SPOOL_DIR=\${FORGE_CLUSTER_SPOOL_DIR-}" >'$MOCK_CHECKOUT/service.env'
if [ "\$FORGE_REQUIRE_EXISTING_STORE" = 1 ] && [ ! -f "\$2/.mock-store-ready" ]; then
    echo 'mock native strict startup refused empty store' >&2
    exit 37
fi
printf '%s\\n' '127.0.0.1:19092 inventory=127.0.0.1:19093'
exec sleep 30
SERVICE
chmod +x "$release/forge-service"
for arg do
    if [ "$arg" = --example ]; then
        mkdir -p "$release/examples"
        cp "$MOCK_DRIVER" "$release/examples/bazel-evidence"
        chmod +x "$release/examples/bazel-evidence"
        break
    fi
done
MOCK
cat >"$root/driver" <<'MOCK'
#!/bin/sh
set -eu
[ -z "${HOME+x}${BAZELRC+x}${FORGE_STORE+x}${CARGO_NET_OFFLINE+x}${RUSTUP_TOOLCHAIN+x}${MOCK_SYSROOT+x}" ]
[ "$PATH" = /usr/bin:/bin ] && [ "$LC_ALL" = C ]
[ -d "$TMPDIR" ]
case $TMPDIR in /*) ;; *) exit 1 ;; esac
printf '%s\n' "$@" >"$0.args"
printf '%s\n' '  warm                6 remote     0 local      1.20 s'
MOCK
printf '\177ELF\000A-server.jar\000' >"$tools/bazel"
printf '\177ELF\000BAZELISK_BASE_URL\000' >"$tools/bazelisk-linux-arm64"
printf '#!/bin/sh\ntouch "$MOCK_CHECKOUT/ran-wrapper"\n' >"$tools/wrapper"
chmod +x "$tools/"*
ln -s "$tools/bazelisk-linux-arm64" "$tools/aliased-bazel"
cp "$tools/bazelisk-linux-arm64" "$tools/renamed-bazel"

launcher=$checkout/try-forge
check_run() {
    target=$1
    bazel=$2
    release=$target/aarch64-unknown-linux-gnu/release
    "$launcher" >"$root/trial.stdout" 2>"$root/trial.stderr"
    printf '%s\n' '  warm                6 remote     0 local      1.20 s' >"$root/expected"
    cmp "$root/expected" "$root/trial.stdout"
    printf '%s\n' 'try-forge: Checking local prerequisites.' \
        'try-forge: Preparing the release service and trial runner with Cargo. A first build can take a while.' \
        'try-forge: Starting the Bazel trial. The warm build reports the first verified remote hits.' >"$root/expected"
    cmp "$root/expected" "$root/trial.stderr"
    printf '%s\n' build --locked --release --bin forge-service --example bazel-evidence \
        --jobs 1 --target aarch64-unknown-linux-gnu --manifest-path "$checkout/native/service/Cargo.toml" \
        --target-dir "$target" >"$root/expected"
    cmp "$root/expected" "$checkout/cargo.args"
    printf '%s\n' run "$release/forge-service" "$bazel" --live-recovery --jobs=3 >"$root/expected"
    cmp "$root/expected" "$release/examples/bazel-evidence.args"
}

MOCK_OS=Darwin "$launcher" --help >"$root/help"
grep -Fq 'CARGO_NET_OFFLINE=true' "$root/help"
grep -Fq -- '--rust-workspace' "$root/help"
grep -Fq -- '--rolling' "$root/help"
grep -Fq -- '--new-cache DIR' "$root/help"
grep -Fq -- '--resume-cache DIR' "$root/help"
grep -Fq -- '--new-large-cache DIR SPOOL' "$root/help"
grep -Fq -- '--resume-large-cache DIR SPOOL' "$root/help"
if "$launcher" extra >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --rust-workspace extra >"$root/error" 2>&1; then exit 1; fi
status=0
"$launcher" --rolling existing-cache >"$root/error" 2>&1 || status=$?
[ "$status" = 2 ]
[ ! -e "$checkout/cargo.args" ]

export MOCK_SYSROOT_EXIT=11
check_run "$checkout/native/service/target" "$tools/bazel"
unset MOCK_SYSROOT_EXIT
cp "$tools/bazel" "$caller/bazel with spaces"
mkdir "$caller/relative scratch"
export BAZEL='./bazel with spaces' CARGO_TARGET_DIR='relative output' TMPDIR='relative scratch'
check_run "$caller/relative output" "$caller/bazel with spaces"
export BAZEL=bazel CARGO_TARGET_DIR="$root/absolute output" TMPDIR="$root"
check_run "$root/absolute output" "$tools/bazel"

release=$CARGO_TARGET_DIR/aarch64-unknown-linux-gnu/release
rm "$release/examples/bazel-evidence.args" "$checkout/cargo.args"
status=0
MOCK_CARGO_EXIT=23 "$launcher" >"$root/trial.stdout" 2>"$root/trial.stderr" || status=$?
[ "$status" = 23 ]
[ ! -s "$root/trial.stdout" ]
grep -Fq 'Preparing the release service and trial runner' "$root/trial.stderr"
if grep -Fq 'Starting the Bazel trial' "$root/trial.stderr"; then exit 1; fi
[ ! -e "$release/examples/bazel-evidence.args" ]
rm "$checkout/cargo.args"

for bad in "$root/no-bazel" "$tools/wrapper" "$tools/aliased-bazel" "$tools/renamed-bazel"; do
    if BAZEL=$bad "$launcher" >"$root/trial.stdout" 2>"$root/error"; then exit 1; fi
    [ ! -s "$root/trial.stdout" ]
    grep -Fq 'standalone' "$root/error"
    [ ! -e "$checkout/cargo.args" ]
done
[ ! -e "$checkout/ran-wrapper" ]
if TMPDIR="$root/missing scratch" "$launcher" >"$root/error" 2>&1; then exit 1; fi
[ ! -e "$checkout/cargo.args" ]
grep -Fq 'TMPDIR must be an existing writable directory' "$root/error"
if MOCK_OS=Darwin "$launcher" >"$root/error" 2>&1; then exit 1; fi
grep -Fq 'requires Linux' "$root/error"
[ ! -e "$checkout/cargo.args" ]

workspace_runner=$checkout/test/team-workspace/run.sh
workspace_refused() {
    expected_error=$1
    shift
    if env "$@" "$launcher" --rust-workspace >"$root/error" 2>&1; then exit 1; fi
    grep -Fq "$expected_error" "$root/error" || { cat "$root/error" >&2; exit 1; }
    [ ! -e "$checkout/cargo.args" ]
    [ ! -e "$release/examples/bazel-evidence.args" ]
}
workspace_refused 'test/team-workspace/run.sh must be executable'
mkdir -p "${workspace_runner%/*}" "$MOCK_SYSROOT/bin"
printf '#!/bin/sh\nexit 99\n' >"$workspace_runner"
workspace_refused 'test/team-workspace/run.sh must be executable'
chmod +x "$workspace_runner"
workspace_refused 'cannot determine the Rust sysroot' MOCK_SYSROOT_EXIT=11
workspace_refused 'Rust sysroot must be absolute' 'MOCK_SYSROOT=relative toolchain'
workspace_refused 'Rust sysroot does not contain an executable bin/rustc'

native_rustc="$root/native compiler with spaces"
printf '#!/bin/sh\nexit 99\n' >"$native_rustc"
ln -s "$native_rustc" "$MOCK_SYSROOT/bin/rustc"
workspace_refused 'Rust sysroot does not contain an executable bin/rustc'
chmod +x "$native_rustc"
export BAZEL='./bazel with spaces' CARGO_TARGET_DIR='relative output' TMPDIR='relative scratch'
release="$caller/relative output/aarch64-unknown-linux-gnu/release"
rm "$release/examples/bazel-evidence.args"
"$launcher" --rust-workspace
printf '%s\n' workspace "$release/forge-service" "$caller/bazel with spaces" \
    "$native_rustc" "$workspace_runner" >"$root/expected"
cmp "$root/expected" "$release/examples/bazel-evidence.args"
printf '%s\n' build --locked --release --bin forge-service --example bazel-evidence \
    --jobs 1 --target aarch64-unknown-linux-gnu --manifest-path "$checkout/native/service/Cargo.toml" \
    --target-dir "$caller/relative output" >"$root/expected"
cmp "$root/expected" "$checkout/cargo.args"

(
    rolling_runner=$checkout/test/disposable-cache/rolling.sh
    rm "$checkout/cargo.args"
    if "$launcher" --rolling >"$root/rolling.stdout" 2>"$root/rolling.stderr"; then exit 1; fi
    grep -Fq 'test/disposable-cache/rolling.sh must be executable' "$root/rolling.stderr"
    [ ! -e "$checkout/cargo.args" ]
    [ ! -s "$root/rolling.stdout" ]

    mkdir -p "${rolling_runner%/*}"
    cat >"$rolling_runner" <<'MOCK'
#!/bin/bash
set -eu
[[ $# == 4 && $1 == --with-growth ]]
shift
[[ -x $1 && -x $2 && -d $3 && ! -L $3 ]]
[[ $PATH == /usr/bin:/bin && $LC_ALL == C ]]
[[ -z ${BAZELRC+x}${FORGE_STORE+x}${CARGO_NET_OFFLINE+x}${MOCK_SYSROOT+x} ]]
[[ $(stat -c %a -- "$3" 2>/dev/null || stat -f %Lp "$3") == 700 ]]
[[ -z $(find "$3" -mindepth 1 -maxdepth 1 -print) ]]
printf '%s\n' "$@" >"$0.args"
printf 'fixture evidence\n' >"$3/evidence"
if [[ -f $0.fail ]]; then
    printf 'fixture failed\n' >&2
    exit 42
fi
printf 'FORGE_DISPOSABLE_ROLLING_PASS %s\n' "$3"
MOCK
    chmod +x "$rolling_runner"
    [ -z "$(find "$caller/relative scratch" -name 'forge-rolling-trial.*' -print)" ]
    status=0
    MOCK_CARGO_EXIT=23 "$launcher" --rolling >"$root/rolling.stdout" 2>"$root/rolling.stderr" || status=$?
    [ "$status" = 23 ]
    [ ! -s "$root/rolling.stdout" ]
    [ ! -e "$rolling_runner.args" ]
    [ -z "$(find "$caller/relative scratch" -name 'forge-rolling-trial.*' -print)" ]

    "$launcher" --rolling >"$root/rolling.stdout" 2>"$root/rolling.stderr"
    printf '%s\n' build --locked --release --bin forge-service --jobs 1 \
        --target aarch64-unknown-linux-gnu --manifest-path "$checkout/native/service/Cargo.toml" \
        --target-dir "$caller/relative output" >"$root/expected"
    cmp "$root/expected" "$checkout/cargo.args"
    evidence_parent=$(sed -n '3p' "$rolling_runner.args")
    case $evidence_parent in "$caller/relative scratch/forge-rolling-trial."*) ;; *) exit 1 ;; esac
    printf '%s\n' "$release/forge-service" "$caller/bazel with spaces" "$evidence_parent" >"$root/expected"
    cmp "$root/expected" "$rolling_runner.args"
    printf 'FORGE_DISPOSABLE_ROLLING_PASS %s\n' "$evidence_parent" >"$root/expected"
    cmp "$root/expected" "$root/rolling.stdout"
    grep -Fq "Evidence will stay under $evidence_parent" "$root/rolling.stderr"

    touch "$rolling_runner.fail"
    status=0
    "$launcher" --rolling >"$root/rolling.stdout" 2>"$root/rolling.stderr" || status=$?
    [ "$status" = 42 ]
    [ ! -s "$root/rolling.stdout" ]
    failed_parent=$(sed -n '3p' "$rolling_runner.args")
    [ "$evidence_parent" != "$failed_parent" ]
    grep -Fxq 'fixture evidence' "$evidence_parent/evidence"
    grep -Fxq 'fixture evidence' "$failed_parent/evidence"
    grep -Fxq 'fixture failed' "$root/rolling.stderr"
)

no_bazel_tools="$root/no-bazel-tools"
mkdir "$no_bazel_tools"
for name in uname cargo rustc; do ln -s "$tools/$name" "$no_bazel_tools/$name"; done
for name in realpath sed mkdir cp chmod env stat find grep cmp cat rm sleep ln od tr; do
    command_path=$(command -v "$name")
    ln -s "$command_path" "$no_bazel_tools/$name"
done

refuse_toolchain() {
    diagnostic=$1
    shift
    if env "$@" "$launcher" >"$root/trial.stdout" 2>"$root/error"; then exit 1; fi
    [ ! -s "$root/trial.stdout" ] && [ ! -e "$checkout/cargo.args" ]
    grep -Fq "$diagnostic" "$root/error"
}
rm -f "$checkout/cargo.args"
refuse_toolchain 'rustc could not start.' MOCK_RUSTC_EXIT=11
rm "$no_bazel_tools/rustc"
refuse_toolchain 'rustc is missing.' "PATH=$no_bazel_tools" "BAZEL=$tools/bazel"
ln -s "$tools/rustc" "$no_bazel_tools/rustc"
rm "$no_bazel_tools/cargo"
refuse_toolchain 'Cargo is missing.' "PATH=$no_bazel_tools" "BAZEL=$tools/bazel"
ln -s "$tools/cargo" "$no_bazel_tools/cargo"

status=0
PATH=$no_bazel_tools BAZEL=$tools/bazel MOCK_CARGO_EXIT=23 "$launcher" \
    >"$root/trial.stdout" 2>"$root/error" || status=$?
[ "$status" = 23 ] && [ ! -s "$root/trial.stdout" ]
grep -Fq 'install a native C toolchain or configure Cargo to use yours' "$root/error"

check_cache_launch() {
    mode=$1
    cache=$2
    strict=$3
    printf '%s\n' build --locked --release --bin forge-service --jobs 1 \
        --target aarch64-unknown-linux-gnu --manifest-path "$checkout/native/service/Cargo.toml" \
        --target-dir "$caller/relative target with spaces" >"$root/expected"
    cmp "$root/expected" "$checkout/cargo.args"
    if grep -Fxq -- '--example' "$checkout/cargo.args"; then exit 1; fi
    printf '%s\n' local-cluster "$cache" 19092 19101 19102 19103 >"$root/expected"
    cmp "$root/expected" "$checkout/service.args"
    printf '%s\n' PATH=/usr/bin:/bin LC_ALL=C "TMPDIR=$root" \
        FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=0 FORGE_MIRROR_ACKS=2 \
        FORGE_FRONTEND_RAM_BYTES=33554432 FORGE_FRONTEND_RAM_ADMISSION=second-hit \
        "FORGE_REQUIRE_EXISTING_STORE=$strict" "FORGE_LOCAL_CREATE_NEW=$((1 - strict))" \
        FORGE_CLUSTER_SPOOL_DIR= >"$root/expected"
    cmp "$root/expected" "$checkout/service.env"
    printf '%s\n' '127.0.0.1:19092 inventory=127.0.0.1:19093' >"$root/expected"
    cmp "$root/expected" "$root/cache.stdout"
    grep -Fq 'Preparing the release service with Cargo.' "$root/cache.stderr"
    grep -Fq -- "--$mode-cache" "$root/cache.stderr"
    grep -Fq "$cache" "$root/cache.stderr"
    # The environment comparison above pins every native setting. Also
    # verify that the launcher explains the same policy in plain language.
    grep -Fq 'Two acknowledgements with repair, 32 MiB second-hit RAM cache.' "$root/cache.stderr"
    grep -Fq 'Wait for the service readiness line.' "$root/cache.stderr"
    grep -Fq -- '--remote_cache=grpc://127.0.0.1:19092' "$root/cache.stderr"
    grep -Fq -- '--remote_instance_name= --noremote_cache_compression' "$root/cache.stderr"
    grep -Fq -- '--remote_accept_cached=true --remote_upload_local_results=true' "$root/cache.stderr" || {
        printf 'Printed build command must override disabled cache reads and uploads.\n' >&2
        exit 1
    }
    grep -Fxq "  service='$caller/relative target with spaces/aarch64-unknown-linux-gnu/release/forge-service'" "$root/cache.stderr"
    grep -Eiq 'dashboard|inventory' "$root/cache.stderr"
    grep -Eiq 'Ctrl[-+]?C' "$root/cache.stderr"
    grep -Fq -- '--resume-cache' "$root/cache.stderr"
}
launch_cache() {
    mode=$1
    argument_root=$2
    cache=$3
    "$launcher" "--$mode-cache" "$argument_root" >"$root/cache.stdout" 2>"$root/cache.stderr" &
    launch_pid=$!
    attempts=0
    while ! grep -Fxq '127.0.0.1:19092 inventory=127.0.0.1:19093' "$root/cache.stdout"; do
        if ! kill -0 "$launch_pid" 2>/dev/null; then
            wait "$launch_pid" || :
            launch_pid=
            echo "launcher exited before service readiness: $mode" >&2
            return 1
        fi
        attempts=$((attempts + 1))
        [ "$attempts" -lt 50 ] || { echo "readiness timed out: $mode" >&2; return 1; }
        sleep 0.1
    done
    kill -0 "$launch_pid" 2>/dev/null || { echo "foreground launcher exited after readiness: $mode" >&2; return 1; }
    attempts=0
    while ! grep -Fq -- '--resume-cache' "$root/cache.stderr"; do
        attempts=$((attempts + 1))
        [ "$attempts" -lt 50 ] || { echo "resume instructions timed out: $mode" >&2; return 1; }
        sleep 0.1
    done
    kill -TERM "$launch_pid"
    status=0
    wait "$launch_pid" || status=$?
    launch_pid=
    [ "$status" = 0 ] || [ "$status" = 143 ] || {
        echo "foreground launcher exit after stop: $status" >&2
        return 1
    }
}
check_large_cache_launch() {
    mode=$1
    cache=$2
    spool=$3
    strict=$4
    printf '%s\n' build --locked --release --bin forge-service --jobs 1 \
        --target aarch64-unknown-linux-gnu --manifest-path "$checkout/native/service/Cargo.toml" \
        --target-dir "$caller/relative target with spaces" >"$root/expected"
    cmp "$root/expected" "$checkout/cargo.args"
    if grep -Fxq -- '--example' "$checkout/cargo.args"; then exit 1; fi
    printf '%s\n' local-cluster "$cache" 19092 19101 19102 19103 >"$root/expected"
    cmp "$root/expected" "$checkout/service.args"
    printf '%s\n' PATH=/usr/bin:/bin LC_ALL=C "TMPDIR=$root" \
        FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=0 FORGE_MIRROR_ACKS=2 \
        FORGE_FRONTEND_RAM_BYTES=33554432 FORGE_FRONTEND_RAM_ADMISSION=second-hit \
        "FORGE_REQUIRE_EXISTING_STORE=$strict" "FORGE_LOCAL_CREATE_NEW=$((1 - strict))" \
        "FORGE_CLUSTER_SPOOL_DIR=$spool" >"$root/expected"
    cmp "$root/expected" "$checkout/service.env"
    printf '%s\n' '127.0.0.1:19092 inventory=127.0.0.1:19093' >"$root/expected"
    cmp "$root/expected" "$root/cache.stdout"
    grep -Fq -- "--$mode-large-cache" "$root/cache.stderr"
    grep -Fq "$cache" "$root/cache.stderr"
    grep -Fq 'Two acknowledgements with repair, 32 MiB second-hit RAM cache.' "$root/cache.stderr"
    grep -Fq 'Wait for the service readiness line.' "$root/cache.stderr"
    grep -Fq -- '--remote_cache=grpc://127.0.0.1:19092' "$root/cache.stderr"
    grep -Eiq 'dashboard|inventory' "$root/cache.stderr"
    grep -Eiq 'Ctrl[-+]?C' "$root/cache.stderr"
    grep -Fq -- '--resume-large-cache' "$root/cache.stderr"
    if ! grep -Fq -- "--resume-large-cache '$cache' '$spool'" "$root/cache.stderr" &&
       ! grep -Fq -- "--resume-large-cache \"$cache\" \"$spool\"" "$root/cache.stderr"; then
        echo 'resume-large command was not safely quoted' >&2
        return 1
    fi
}
launch_large_cache() {
    mode=$1
    argument_root=$2
    argument_spool=$3
    cache=$4
    spool=$5
    "$launcher" "--$mode-large-cache" "$argument_root" "$argument_spool" \
        >"$root/cache.stdout" 2>"$root/cache.stderr" &
    launch_pid=$!
    attempts=0
    while ! grep -Fxq '127.0.0.1:19092 inventory=127.0.0.1:19093' "$root/cache.stdout"; do
        if ! kill -0 "$launch_pid" 2>/dev/null; then
            wait "$launch_pid" || :
            launch_pid=
            echo "launcher exited before service readiness: $mode-large" >&2
            return 1
        fi
        attempts=$((attempts + 1))
        [ "$attempts" -lt 50 ] || { echo "readiness timed out: $mode-large" >&2; return 1; }
        sleep 0.1
    done
    kill -0 "$launch_pid" 2>/dev/null || { echo "foreground launcher exited after readiness: $mode-large" >&2; return 1; }
    attempts=0
    while ! grep -Fq -- '--resume-large-cache' "$root/cache.stderr"; do
        attempts=$((attempts + 1))
        [ "$attempts" -lt 50 ] || { echo "resume instructions timed out: $mode-large" >&2; return 1; }
        sleep 0.1
    done
    strict=0
    [ "$mode" != resume ] || strict=1
    check_large_cache_launch "$mode" "$cache" "$spool" "$strict"
    kill -TERM "$launch_pid"
    status=0
    wait "$launch_pid" || status=$?
    launch_pid=
    [ "$status" = 0 ] || [ "$status" = 143 ] || {
        echo "foreground launcher exit after stop: $status" >&2
        return 1
    }
}

unset BAZEL
export PATH="$no_bazel_tools" CARGO_TARGET_DIR='relative target with spaces' TMPDIR="$root"
export BAZEL="$root/not installed bazel"
export FORGE_CLUSTER_DASHBOARD=0 FORGE_INVENTORY_PORT=9093 FORGE_MIRROR_ACKS=3
export FORGE_FRONTEND_RAM_BYTES=1 FORGE_FRONTEND_RAM_ADMISSION=first-hit
export FORGE_REQUIRE_EXISTING_STORE=1
rm -f "$checkout/cargo.args" "$checkout/service.args" "$checkout/service.env"
if "$launcher" --new-cache >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --new-cache "$caller/missing argument" extra >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --resume-cache >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --resume-cache "$caller/missing argument" extra >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --new-large-cache >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --new-large-cache "$caller/new large cache" >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --new-large-cache "$caller/new large cache" "$caller/spool" extra >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --resume-large-cache >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --resume-large-cache "$caller/resume large cache" >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --resume-large-cache "$caller/resume large cache" "$caller/spool" extra >"$root/error" 2>&1; then exit 1; fi
[ ! -e "$checkout/cargo.args" ] && [ ! -e "$checkout/service.args" ]
[ ! -e "$caller/new large cache" ] && [ ! -e "$caller/resume large cache" ]
new_parent="$caller/persistent roots"
new_relative='persistent roots/new cache with spaces'
new_root="$caller/$new_relative"
mkdir "$new_parent"
[ ! -e "$new_root" ] && [ ! -L "$new_root" ]
rm -f "$checkout/service.args" "$checkout/service.env"
launch_cache new "$new_relative" "$new_root"
[ -d "$new_root" ] && [ ! -L "$new_root" ]
new_mode=$(stat -c %a "$new_root" 2>/dev/null || stat -f %Lp "$new_root")
[ "$new_mode" = 700 ]
check_cache_launch new "$new_root" 0
if ! grep -Fq -- "--resume-cache '$new_root'" "$root/cache.stderr" &&
   ! grep -Fq -- "--resume-cache \"$new_root\"" "$root/cache.stderr"; then
    echo 'resume command was not printed with a safely quoted root' >&2
    exit 1
fi

build_failure_root="$caller/cache whose build fails"
rm -f "$checkout/service.args" "$checkout/service.env"
status=0
MOCK_CARGO_EXIT=23 "$launcher" --new-cache "$build_failure_root" >"$root/error" 2>&1 || status=$?
[ "$status" = 23 ]
[ ! -e "$build_failure_root" ] && [ ! -L "$build_failure_root" ]
[ ! -e "$checkout/service.args" ]

printf '%s\n' 'keep this user file' >"$new_root/user-data"
rm -f "$checkout/service.args" "$checkout/service.env"
if "$launcher" --new-cache "$new_root" >"$root/error" 2>&1; then exit 1; fi
grep -Fq 'keep this user file' "$new_root/user-data"
[ ! -e "$checkout/service.args" ]
protected="$caller/protected target"
mkdir "$protected"
printf '%s\n' 'protected' >"$protected/keep"
new_link="$caller/new cache link"
ln -s "$protected" "$new_link"
if "$launcher" --new-cache "$new_link" >"$root/error" 2>&1; then exit 1; fi
[ -L "$new_link" ] && [ -d "$protected" ]
grep -Fq 'protected' "$protected/keep"
[ ! -e "$checkout/service.args" ]
missing_parent="$caller/missing parent/new cache"
if "$launcher" --new-cache "$missing_parent" >"$root/error" 2>&1; then exit 1; fi
[ ! -e "${missing_parent%/*}" ]
[ ! -e "$checkout/service.args" ]

resume_missing="$caller/missing resume root"
if "$launcher" --resume-cache "$resume_missing" >"$root/error" 2>&1; then exit 1; fi
[ ! -e "$resume_missing" ] && [ ! -e "$checkout/service.args" ]
resume_link="$caller/resume root link"
ln -s "$protected" "$resume_link"
if "$launcher" --resume-cache "$resume_link" >"$root/error" 2>&1; then exit 1; fi
[ -L "$resume_link" ] && [ ! -e "$checkout/service.args" ]

empty_resume="$caller/empty existing root"
mkdir "$empty_resume"
rm -f "$checkout/service.args" "$checkout/service.env"
status=0
"$launcher" --resume-cache "$empty_resume" >"$root/cache.stdout" 2>"$root/cache.stderr" || status=$?
[ "$status" = 37 ]
[ ! -s "$root/cache.stdout" ]
grep -Fq 'mock native strict startup refused empty store' "$root/cache.stderr"
[ -s "$checkout/service.args" ] && [ -s "$checkout/service.env" ]
printf '%s\n' local-cluster "$empty_resume" 19092 19101 19102 19103 >"$root/expected"
cmp "$root/expected" "$checkout/service.args"
grep -Fxq 'FORGE_REQUIRE_EXISTING_STORE=1' "$checkout/service.env"
[ -z "$(find "$empty_resume" -mindepth 1 -print -quit)" ]

resume_root="$caller/resume cache with spaces"
mkdir "$resume_root"
printf '%s\n' existing >"$resume_root/.mock-store-ready"
rm -f "$checkout/service.args" "$checkout/service.env"
export FORGE_REQUIRE_EXISTING_STORE=0
launch_cache resume 'resume cache with spaces' "$resume_root"
check_cache_launch resume "$resume_root" 1
printf '%s\n' existing >"$root/expected"
cmp "$root/expected" "$resume_root/.mock-store-ready"
large_spool_relative='large spools/spool with spaces'
large_spool="$caller/$large_spool_relative"
mkdir -p "${large_spool%/*}"
mkdir "$large_spool"
printf '%s\n' 'spool fixture remains intact' >"$large_spool/keep"
missing_large_root="$caller/new large cache with missing spool"
missing_large_spool="$caller/missing large spool"
rm -f "$checkout/cargo.args" "$checkout/service.args" "$checkout/service.env"
if "$launcher" --new-large-cache "$missing_large_root" "$missing_large_spool" >"$root/error" 2>&1; then exit 1; fi
[ ! -e "$missing_large_root" ] && [ ! -L "$missing_large_root" ]
[ ! -e "$checkout/cargo.args" ] && [ ! -e "$checkout/service.args" ]
grep -Fq 'spool' "$root/error"

large_build_failure_root="$caller/new large cache whose build fails"
rm -f "$checkout/cargo.args" "$checkout/service.args" "$checkout/service.env"
status=0
MOCK_CARGO_EXIT=23 "$launcher" --new-large-cache "$large_build_failure_root" "$large_spool" \
    >"$root/error" 2>&1 || status=$?
[ "$status" = 23 ]
[ ! -e "$large_build_failure_root" ] && [ ! -L "$large_build_failure_root" ]
[ ! -e "$checkout/service.args" ]

new_large_relative='persistent roots/new large cache with spaces'
new_large_root="$caller/$new_large_relative"
[ ! -e "$new_large_root" ] && [ ! -L "$new_large_root" ]
launch_large_cache new "$new_large_relative" "$large_spool" \
    "$new_large_root" "$large_spool"
[ -d "$new_large_root" ] && [ ! -L "$new_large_root" ]
new_large_mode=$(stat -c %a "$new_large_root" 2>/dev/null || stat -f %Lp "$new_large_root")
[ "$new_large_mode" = 700 ]
check_large_cache_launch new "$new_large_root" "$large_spool" 0
printf '%s\n' 'spool fixture remains intact' >"$root/expected"
cmp "$root/expected" "$large_spool/keep"

large_resume_root="$caller/resume large cache with spaces"
mkdir "$large_resume_root"
printf '%s\n' existing >"$large_resume_root/.mock-store-ready"
rm -f "$checkout/service.args" "$checkout/service.env"
launch_large_cache resume "$large_resume_root" "$large_spool_relative" \
    "$large_resume_root" "$large_spool"
check_large_cache_launch resume "$large_resume_root" "$large_spool" 1
printf '%s\n' existing >"$root/expected"
cmp "$root/expected" "$large_resume_root/.mock-store-ready"

rm -f "$checkout/cargo.args" "$checkout/service.args" "$checkout/service.env"
if "$launcher" --resume-large-cache "$large_resume_root" "$missing_large_spool" >"$root/error" 2>&1; then exit 1; fi
grep -Fq 'spool' "$root/error"
[ ! -e "$checkout/cargo.args" ] && [ ! -e "$checkout/service.args" ]
printf '%s\n' existing >"$root/expected"
cmp "$root/expected" "$large_resume_root/.mock-store-ready"

same_root="$caller/shared spool and cache"
mkdir "$same_root"
printf '%s\n' existing >"$same_root/.mock-store-ready"
alias_parent="$caller/spool alias parent"
mkdir "$alias_parent"
same_spool_alias="$alias_parent/../shared spool and cache"
rm -f "$checkout/cargo.args" "$checkout/service.args" "$checkout/service.env"
if "$launcher" --resume-large-cache "$same_root" "$same_spool_alias" >"$root/error" 2>&1; then exit 1; fi
[ ! -e "$checkout/service.args" ]
grep -Fq 'spool' "$root/error"
printf '%s\n' existing >"$root/expected"
cmp "$root/expected" "$same_root/.mock-store-ready"

spool_link="$caller/spool link"
ln -s "$large_spool" "$spool_link"
symlink_large_root="$caller/new cache with spool link"
rm -f "$checkout/cargo.args" "$checkout/service.args" "$checkout/service.env"
if "$launcher" --new-large-cache "$symlink_large_root" "$spool_link" >"$root/error" 2>&1; then exit 1; fi
[ ! -e "$symlink_large_root" ] && [ ! -e "$checkout/service.args" ]
[ -L "$spool_link" ] && [ -d "$large_spool" ]
grep -Fq 'spool' "$root/error"

spool_file="$caller/spool is not a directory"
printf '%s\n' preserve >"$spool_file"
file_spool_root="$caller/new cache with file spool"
rm -f "$checkout/cargo.args" "$checkout/service.args" "$checkout/service.env"
if "$launcher" --new-large-cache "$file_spool_root" "$spool_file" >"$root/error" 2>&1; then exit 1; fi
[ ! -e "$file_spool_root" ] && [ ! -e "$checkout/service.args" ]
grep -Fq 'spool' "$root/error"
printf '%s\n' preserve >"$root/expected"
cmp "$root/expected" "$spool_file"

empty_large_resume="$caller/empty existing large cache"
mkdir "$empty_large_resume"
rm -f "$checkout/service.args" "$checkout/service.env"
status=0
"$launcher" --resume-large-cache "$empty_large_resume" "$large_spool" \
    >"$root/cache.stdout" 2>"$root/cache.stderr" || status=$?
[ "$status" = 37 ]
[ ! -s "$root/cache.stdout" ]
grep -Fq 'mock native strict startup refused empty store' "$root/cache.stderr"
grep -Fxq "FORGE_CLUSTER_SPOOL_DIR=$large_spool" "$checkout/service.env"
[ -z "$(find "$empty_large_resume" -mindepth 1 -print -quit)" ]

# Run the commands exactly as printed in the guide, using private doubles.
(
    PATH=/usr/bin:/bin:/sbin
    project_blocks "$root/project-doc"
    . "$root/project-doc/settings"
    . "$root/project-doc/functions"
    export BAZEL="$root/project bazel"
    service="$root/project 'forge'"
    target=//:fixture
    output="$PWD/bazel-bin/fixture with spaces"
    printf '%s\n' 'build --remote_instance_name=team-builds --remote_cache_compression' \
        'build --remote_accept_cached=false --remote_upload_local_results=false' \
        'build --experimental_convenience_symlinks=ignore --symlink_prefix=ci-' >.bazelrc
    mkdir "$root/stale project outputs"
    printf '%s\n' fixture >"$root/stale project outputs/fixture with spaces"
    ln -s "$root/stale project outputs" bazel-bin
    cat >"$BAZEL" <<'MOCK'
#!/bin/sh
set -eu
# Model workspace defaults and their command-line overrides. A real Kiln
# router refuses a named instance, including in GetCapabilities.
grep -Fxq 'build --remote_instance_name=team-builds --remote_cache_compression' .bazelrc
grep -Fxq 'build --remote_accept_cached=false --remote_upload_local_results=false' .bazelrc
grep -Fxq 'build --experimental_convenience_symlinks=ignore --symlink_prefix=ci-' .bazelrc
instance=team-builds
compression=1
symlinks=ignore
prefix=ci-
for arg do
    case $arg in
        --remote_instance_name=*) instance=${arg#*=} ;;
        --noremote_cache_compression) compression=0 ;;
        --remote_cache_compression) compression=1 ;;
        --experimental_convenience_symlinks=*) symlinks=${arg#*=} ;;
        --symlink_prefix=*) prefix=${arg#*=} ;;
    esac
done
if [ -n "$instance" ] || [ "$compression" -ne 0 ]; then
    printf 'Private fixture expected the default instance and identity encoding.\n' >&2
    exit 1
fi
[ "$#" -eq 17 ]
[ "$1 $3" = '--batch build' ]
case $2 in --output_base=/*) base=${2#*=} ;; *) exit 1 ;; esac
phase=${base##*/}
remote_cache=grpc://127.0.0.1:19092
if [ "$phase" = no-cache ]; then remote_cache=; fi
[ "$4 $5 $6" = "--remote_cache=$remote_cache --remote_instance_name= --noremote_cache_compression" ]
[ "$7 $8 $9" = '--remote_executor= --disk_cache= --noexperimental_remote_cache_async' ]
shift 9
[ "$1 $2" = '--experimental_convenience_symlinks=normal --symlink_prefix=bazel-' ]
shift 2
[ "$1 $2" = "--remote_download_outputs=all --execution_log_json_file=${base%/*}/$phase.json" ]
shift 2
[ "$3 $4" = '-- //:fixture' ]
case $phase:$1:$2 in
    seed:--noremote_accept_cached:--remote_upload_local_results|\
    no-cache:--noremote_accept_cached:--noremote_upload_local_results) ;;
    warm:--remote_accept_cached:--noremote_upload_local_results|\
    reopened:--remote_accept_cached:--noremote_upload_local_results|\
    unindexed:--remote_accept_cached:--noremote_upload_local_results|\
    fallback:--remote_accept_cached:--noremote_upload_local_results|\
    changed:--remote_accept_cached:--noremote_upload_local_results|\
    stale:--remote_accept_cached:--noremote_upload_local_results) ;;
    *) exit 1 ;;
esac
mkdir -p "$base/bin"
printf '%s\n' "$phase" >"${base%/*}/$phase.json"
if [ "$phase" = stale ]; then exit 0; fi
contents=fixture
if [ "$phase" = changed ] || [ "${ROLLBACK_CONTROL:-}" = wrong-bytes ]; then contents=wrong; fi
printf '%s\n' "$contents" >"$base/bin/fixture with spaces"
printf '%s\n' 'internal note outside the spawn log' >"$base/bin/internal.txt"
if [ "$symlinks" = normal ]; then ln -sfn "$base/bin" "${prefix}bin"; fi
MOCK
    cat >"$service" <<'MOCK'
#!/bin/sh
set -eu
[ "$#" -eq 3 ]
[ "$1" = explain ]
[ "$(cat "$2")" = seed ]
hits=1
case $(cat "$3") in
    warm|reopened|unindexed|changed) local_runs=0 ;;
    fallback) local_runs=1 ;;
    no-cache)
        hits=0; local_runs=1
        if [ "${ROLLBACK_CONTROL:-}" = remote-hit ]; then hits=1; local_runs=0; fi
        ;;
    *) exit 1 ;;
esac
printf 'Bazel spawn log comparison\nAfter outcomes | remote hits: %s | disk hits: 0 | local executions: %s | remote executions: 0 | unknown outcomes: 0\n' "$hits" "$local_runs"
MOCK
    chmod +x "$BAZEL" "$service"
    . "$root/project-doc/seed"
    seed_internal=$(output=bazel-bin/internal.txt proof_output seed)
    . "$root/project-doc/warm" >"$root/project.stdout"
    digest=$(printf '%s\n' fixture | sha256sum)
    grep -Fxq "Confirm selected digest in inventory: http://$inventory/lookup?hash=${digest%% *}" "$root/project.stdout"
    inventory=127.0.0.1:19094
    proof_hit reopened >"$root/project.stdout"
    grep -Fxq "Confirm selected digest in inventory: http://$inventory/lookup?hash=${digest%% *}" "$root/project.stdout"

    # The same warm hit report can accompany an output outside the spawn log.
    (
        output=bazel-bin/internal.txt
        seed_output=$seed_internal
        proof_hit unindexed
    ) >"$root/project.stdout"
    internal=$(printf '%s\n' 'internal note outside the spawn log' | sha256sum)
    [ "${internal%% *}" != "${digest%% *}" ]
    grep -Fq 'After outcomes | remote hits: 1 | disk hits: 0 | local executions: 0' "$root/project.stdout"
    grep -Fxq "Confirm selected digest in inventory: http://$inventory/lookup?hash=${internal%% *}" "$root/project.stdout"

    rejects_proof() {
        if proof_hit "$1" >"$root/project.stdout" 2>"$root/project.stderr"; then exit 1; fi
        if grep -Fq 'Confirm selected digest in inventory:' "$root/project.stdout"; then exit 1; fi
        grep -Fq "$2" "$root/project.stderr"
    }
    rejects_proof warm 'Proof output base already exists'
    rejects_proof fallback 'Expected remote hits with zero executions'
    rejects_proof stale 'Expected a nonempty file from the stale output base'
    rejects_proof changed 'Output bytes differ from the seed build'
    . "$root/project-doc/rollback" >"$root/project-rollback.stdout"
    grep -Fxq 'After outcomes | remote hits: 0 | disk hits: 0 | local executions: 1 | remote executions: 0 | unknown outcomes: 0' \
        "$root/project-rollback.stdout"
    for control in remote-hit wrong-bytes; do
        (
            original=$check
            check=$(mktemp -d "$root/rollback-control.XXXXXXXX")
            cp "$original/seed.json" "$check/seed.json"
            export ROLLBACK_CONTROL=$control
            set +e
            . "$root/project-doc/rollback" >"$root/project-rollback-$control.log" 2>&1
            status=$?
            set -e
            [ "$status" = 1 ] || { printf 'Unexpected rollback status %s: %s\n' "$status" "$control" >&2; exit 1; }
            case $control in
                remote-hit)
                    grep -Fq 'After outcomes | remote hits: 1' "$check/no-cache.report" ;;
                wrong-bytes)
                    grep -Fxq wrong "$check/no-cache/bin/fixture with spaces"
                    [ ! -e "$check/no-cache.report" ] ;;
            esac
        )
    done
)
printf '%s\n' 'try-forge launcher and project proof checks passed'
