#!/bin/sh
# Launcher contract only. Cargo, rustc and the built runner are local doubles.
set -eu
repo=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd -P)
root=$(mktemp -d "${TMPDIR:-/tmp}/forge-launcher.XXXXXXXX")
trap 'rm -rf "$root"' 0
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
export PATH="$tools:/usr/bin:/bin"
unset BAZEL CARGO_TARGET_DIR
cat >"$tools/uname" <<'MOCK'
#!/bin/sh
printf '%s\n' "${MOCK_OS:-Linux}"
MOCK
cat >"$tools/rustc" <<'MOCK'
#!/bin/sh
set -eu
[ "$#:$1" = '1:-vV' ]
[ "$PWD" = "$MOCK_CHECKOUT" ]
printf 'rustc 1.89.0\nhost: aarch64-unknown-linux-gnu\n'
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
mkdir -p "$release/examples"
printf '#!/bin/sh\nexit 99\n' >"$release/forge-service"
cp "$MOCK_DRIVER" "$release/examples/bazel-evidence"
chmod +x "$release/forge-service" "$release/examples/bazel-evidence"
MOCK
cat >"$root/driver" <<'MOCK'
#!/bin/sh
set -eu
[ -z "${HOME+x}${BAZELRC+x}${FORGE_STORE+x}${CARGO_NET_OFFLINE+x}" ]
[ -d "$TMPDIR" ]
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
if "$launcher" extra >"$root/error" 2>&1; then exit 1; fi
[ ! -e "$checkout/cargo.args" ]

check_run "$checkout/native/service/target" "$tools/bazel"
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
printf '%s\n' 'try-forge launcher checks passed'
