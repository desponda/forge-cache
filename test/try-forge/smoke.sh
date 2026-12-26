#!/bin/sh
# Launcher contract only. Cargo, rustc and the built runner are local doubles.
set -eu
repo=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd -P)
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
    1:-vV:) printf 'rustc 1.89.0\nhost: aarch64-unknown-linux-gnu\n' ;;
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
    "FORGE_LOCAL_CREATE_NEW=\$FORGE_LOCAL_CREATE_NEW" >'$MOCK_CHECKOUT/service.env'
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
    "$launcher"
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
grep -Fq -- '--new-cache DIR' "$root/help"
grep -Fq -- '--resume-cache DIR' "$root/help"
if "$launcher" extra >"$root/error" 2>&1; then exit 1; fi
if "$launcher" --rust-workspace extra >"$root/error" 2>&1; then exit 1; fi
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
MOCK_CARGO_EXIT=23 "$launcher" || status=$?
[ "$status" = 23 ]
[ ! -e "$release/examples/bazel-evidence.args" ]
rm "$checkout/cargo.args"

for bad in "$root/no-bazel" "$tools/wrapper" "$tools/aliased-bazel" "$tools/renamed-bazel"; do
    if BAZEL=$bad "$launcher" >"$root/error" 2>&1; then exit 1; fi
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

no_bazel_tools="$root/no-bazel-tools"
mkdir "$no_bazel_tools"
for name in uname cargo rustc; do ln -s "$tools/$name" "$no_bazel_tools/$name"; done
for name in realpath sed mkdir cp chmod env stat find grep cmp cat rm sleep ln; do
    command_path=$(command -v "$name")
    ln -s "$command_path" "$no_bazel_tools/$name"
done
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
        "FORGE_REQUIRE_EXISTING_STORE=$strict" "FORGE_LOCAL_CREATE_NEW=$((1 - strict))" >"$root/expected"
    cmp "$root/expected" "$checkout/service.env"
    printf '%s\n' '127.0.0.1:19092 inventory=127.0.0.1:19093' >"$root/expected"
    cmp "$root/expected" "$root/cache.stdout"
    grep -Fq -- "--$mode-cache" "$root/cache.stderr"
    grep -Fq "$cache" "$root/cache.stderr"
    # The environment comparison above pins every native setting. Also
    # verify that the launcher explains the same policy in plain language.
    grep -Fq 'Two acknowledgements with repair, 32 MiB second-hit RAM cache.' "$root/cache.stderr"
    grep -Fq 'Wait for the service readiness line.' "$root/cache.stderr"
    grep -Fq -- '--remote_cache=grpc://127.0.0.1:19092' "$root/cache.stderr"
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
[ ! -e "$checkout/cargo.args" ] && [ ! -e "$checkout/service.args" ]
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
printf '%s\n' 'try-forge launcher checks passed'
