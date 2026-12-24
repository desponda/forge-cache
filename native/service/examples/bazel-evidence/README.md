# Bazel action and output evidence

`bazel-evidence` checks the three-bundle fixture used by
[`test/bazel/check.py`](../../../../test/bazel/check.py). It reads Bazel's
concatenated JSON execution log and requires one action record per requested
artifact. The expected misses are explicit filenames. Every other requested
action must report a remote cache hit. Each output is compared byte for byte
with an independent evaluation of the current inputs. The report includes the
verified byte length and SHA-256 for each artifact.

Use one private scratch root per run. The tool creates `ROOT/fixture` and
refuses to reuse it. For each phase, Bazel writes its output tree to
`ROOT/PHASE` and execution log to `ROOT/PHASE.json`. The build caller must
check that both paths are absent before starting Bazel, require a successful
build, and verify the phase before editing the fixture or running another
phase. Bazel updates its `bazel-bin` symlink with each new output base.
Verification refuses a symlinked output base, a `bazel-bin` pointing at a
different tree, symlinked artifacts, and unrequested index files. The fixture
and its logs are trusted local test inputs. Keep the fixture quiescent while
verifying it.

## Offline validator tests

From the repository root on Linux with the locked Rust packages already cached:

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example bazel-evidence
cargo clippy --offline --locked --manifest-path native/service/Cargo.toml --example bazel-evidence -- -D warnings
```

The tests create disposable execution logs and output files. They exercise
mixed hits and misses, exact size and digest reporting, stale artifacts,
malformed evidence, and input bounds. Logs are limited to 4 MiB and 1,024
records. Each source is limited to 64 KiB. The tests require symlink support.

## Optional live comparison

Use a Linux environment with Bazel 7.6.1 and GNU `timeout` already installed,
outbound access restricted to loopback, and a fresh disposable Forge owner
already listening on loopback. Build the example offline from the repository
root. Set `EVIDENCE` to the absolute path of the example executable and
`PORT` to the disposable owner's port.

```sh
cargo build --offline --locked --manifest-path native/service/Cargo.toml --example bazel-evidence
```

Run the snippet below in a disposable shell. The same owner must stay up for
all six phases. Use the default Cargo target directory's
`native/service/target/debug/examples/bazel-evidence` unless your build
overrode it.

```sh
set -eu
command -v bazel >/dev/null
test "$(timeout 10s bazel --version)" = 'bazel 7.6.1'
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
"$EVIDENCE" fixture "$root"

phase() {
  name=$1
  shift
  test ! -e "$root/$name" && test ! -L "$root/$name" || return 1
  test ! -e "$root/$name.json" && test ! -L "$root/$name.json" || return 1
  group=
  if [ "${1-}" = --index ]; then group=--output_groups=+source_index; fi
  (
    cd "$root/fixture"
    timeout --kill-after=5s 90s bazel --ignore_all_rc_files --batch \
      --output_user_root="$root/user" --output_base="$root/$name" build \
      --noenable_bzlmod --repository_disable_download --noshow_progress \
      --color=no --jobs=3 --noexperimental_remote_cache_async \
      --remote_cache="grpc://127.0.0.1:$PORT" --remote_download_outputs=all \
      --execution_log_json_file="$root/$name.json" ${group:+"$group"} //:all
  ) || return 1
  "$EVIDENCE" verify "$root" "$name" "$@"
}

phase cold admin.bundle shop.bundle isolated.bundle
phase warm
phase extended --index admin.sources shop.sources isolated.sources
phase extended-warm --index
printf '%s\n' '// admin v2' > "$root/fixture/admin.js"
phase leaf --index admin.bundle admin.sources
printf '%s\n' '// shared changed' > "$root/fixture/shared.js"
phase shared --index admin.bundle shop.bundle admin.sources shop.sources
```

The validator covers per-build action and byte evidence. Continue to use the
existing Python replay for owner lifecycle, outage, inventory, and repair
checks. Live comparison with Bazel is required before changing the CI replay.
