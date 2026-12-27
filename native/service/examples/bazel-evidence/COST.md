# Bazel storage cost replay

For the same build sequence through a router with **one or three copies**,
use the [dedicated-disk runner](../../../../docs/BAZEL_BUILD_COST.md).
The single-owner procedure below is a direct service control.

Run on an isolated Linux host or guest with only loopback connectivity and a
local standalone Bazel 7.6.1 binary. The replay uses one Forge owner. The
shell manages the owner separately from `bazel-evidence`, which creates
inputs and verifies each completed build.

From the repository root with locked crates cached, build the service and
verifier. Set `BAZEL` to the absolute executable path and `DATA_PARENT` to
an existing private directory on the intended storage filesystem. Use a
separate scratch filesystem if collecting storage-device I/O.

```bash
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --bin forge-service --example bazel-evidence
export FORGE_SERVICE="$PWD/native/service/target/release/forge-service"
export BAZEL_EVIDENCE="$PWD/native/service/target/release/examples/bazel-evidence"
```

Save the following as a Bash script and run it in the isolated environment
with GNU `timeout` and port 19090 available. It allocates fresh private
directories and leaves their logs and data available for inspection.

```bash
set -euo pipefail
: "${BAZEL:?Set BAZEL to the standalone Bazel 7.6.1 executable}"
: "${FORGE_SERVICE:?Set FORGE_SERVICE to the owner executable}"
: "${BAZEL_EVIDENCE:?Set BAZEL_EVIDENCE to the verifier executable}"
: "${DATA_PARENT:?Set DATA_PARENT to an existing private storage directory}"
for binary in "$BAZEL" "$FORGE_SERVICE" "$BAZEL_EVIDENCE"; do
  [[ "$binary" = /* && -f "$binary" && -x "$binary" ]]
done

umask 077
root=$(mktemp -d "$(realpath -- "${TMPDIR:-/tmp}")/forge-bazel-cost.XXXXXXXX")
volume=$(mktemp -d "$(realpath -- "$DATA_PARENT")/forge-bazel-cost.XXXXXXXX")
store=$volume/store
mkdir -- "$store" "$root/home" "$root/tmp" "$root/user"
port=19090
owner_pid=

wait_for_owner_exit() {
  local deadline=$((SECONDS + $1))
  while kill -0 "$owner_pid" 2>/dev/null; do
    (( SECONDS < deadline )) || return 1
    sleep 0.1
  done
}

stop_owner() {
  local failed=0
  kill -TERM "$owner_pid" 2>/dev/null || failed=1
  if ! wait_for_owner_exit 35; then
    failed=1
    kill -KILL "$owner_pid" 2>/dev/null || :
    if ! wait_for_owner_exit 5; then
      printf 'Owner PID %s did not exit. Preserve both run directories.\n' "$owner_pid" >&2
      return 1
    fi
  fi
  wait "$owner_pid" || failed=1
  owner_pid=
  return "$failed"
}

cleanup() {
  local status=$?
  if [[ -n "$owner_pid" ]]; then
    stop_owner || status=1
  fi
  printf 'Scratch: %s\nStore: %s\n' "$root" "$store" >&2
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_owner() {
  local strict=$1 tag=$2 deadline=$((SECONDS + 10))
  local ready="$root/owner-$tag.stdout"
  env -i PATH=/usr/bin:/bin LC_ALL=C \
    FORGE_REQUIRE_EXISTING_STORE="$strict" FORGE_MAX_BYTES=402653184 \
    "$FORGE_SERVICE" "$store" "$port" >"$ready" 2>"$root/owner-$tag.stderr" &
  owner_pid=$!
  until [[ -f "$ready" && $(<"$ready") == "127.0.0.1:$port" ]]; do
    if ! kill -0 "$owner_pid" 2>/dev/null || (( SECONDS >= deadline )); then
      tail -n 12 "$root/owner-$tag.stderr" >&2
      return 1
    fi
    sleep 0.1
  done
  kill -0 "$owner_pid"
}

build() {
  local phase=$1 log="$root/$1.log"
  local -a remote=()
  [[ ! -e "$root/$phase" && ! -L "$root/$phase" ]]
  [[ ! -e "$root/$phase.json" && ! -L "$root/$phase.json" ]]
  case "$phase" in
    control) ;;
    cold|edit|warm|reopen)
      remote=(--remote_cache="grpc://127.0.0.1:$port" --noremote_cache_compression)
      if [[ "$phase" == warm || "$phase" == reopen ]]; then
        remote+=(--noremote_upload_local_results)
      fi
      ;;
    *) return 2 ;;
  esac
  if ! (
    cd -- "$root/fixture" || exit 1
    exec timeout -k 3s 64s env -i HOME="$root/home" TMPDIR="$root/tmp" \
      PATH=/usr/bin:/bin "$BAZEL" --ignore_all_rc_files --batch \
      --host_jvm_args=-Xmx512m --output_user_root="$root/user" \
      --output_base="$root/$phase" build --noenable_bzlmod \
      --repository_disable_download --noshow_progress --color=no \
      --noexperimental_remote_cache_async --remote_download_outputs=all --jobs=3 \
      --execution_log_json_file="$root/$phase.json" "${remote[@]}" //:all
  ) >"$log" 2>&1; then
    tail -n 18 "$log" >&2
    return 1
  fi
  if grep -iE '(WARNING:.*(cache|upload|remote|rpc)|ERROR:)' "$log" >&2; then
    return 1
  fi
  if [[ -n "$owner_pid" ]]; then kill -0 "$owner_pid"; fi
  "$BAZEL_EVIDENCE" cost-verify "$root" "$phase" >"$root/$phase.report"
  head -n 1 "$root/$phase.report"
}

version=$(timeout -k 3s 10s env -i HOME="$root/home" TMPDIR="$root/tmp" \
  PATH=/usr/bin:/bin "$BAZEL" --version)
[[ "$version" == 'bazel 7.6.1' ]]
"$BAZEL_EVIDENCE" cost-fixture "$root"
build control
start_owner 0 initial
build cold
build warm
"$BAZEL_EVIDENCE" cost-edit "$root"
build edit
stop_owner
start_owner 1 reopened
build reopen
stop_owner
```

Every phase uses a new output base and verifies before the next phase updates
`bazel-bin`. The shared Bazel user root holds the local install. Batch mode
and distinct output bases prevent reuse of an earlier phase's local action
state. The control has no remote endpoint. Warm and reopen disable uploads
to keep their hit checks from repopulating the owner. The reopen uses the
original store and port, with strict startup after a successful stop.

The verifier requires the action records for `part00.blob` through
`part63.blob` under the phase's `execroot/cost_fixture/bazel-out/<config>/bin`.
Each of the 64 `ForgeArtifact` actions copies one 256 KiB input. The edit
changes a 4 KiB window in every fourth input. The verifier checks successful
exit status, the single declared input, the actual output, the hit status
and the runner. The digests and lengths in the execution log must match
the deterministic corpus and the files on disk. This catches an old warm
log reused with the edited files. Keep the phase logs separate even when
their expected contents match.

| Phase | Remote hits out of 64 | Local executions out of 64 | New logical cache output |
| --- | ---: | ---: | ---: |
| Control | 0 | 64 | 0 MiB |
| Cold | 0 | 64 | 16 MiB |
| Warm | 64 | 0 | 0 MiB |
| Edit | 48 | 16 | 4 MiB |
| Reopen | 64 | 0 | 0 MiB |

For write cost per new logical output byte, use 16,777,216 bytes for cold
and 4,194,304 bytes for edit, or 20,971,520 combined. The 65,536 changed input
bytes in the edit describe the edit size. Report raw write bytes and flush
counts for the phases with zero new output. Keep process I/O, file lengths,
filesystem allocation and device counters separate. For device samples,
record the idle device and bracket each phase on the same dedicated volume
with equivalent sync boundaries outside the timed build. Save the executable
revisions, environment, phase logs, verifier reports and raw counter samples.

These are expected workload counts. A successful run verifies one loopback
owner across a clean process restart. Power-loss durability, physical-media
write amplification and sustained throughput require separate evidence.
