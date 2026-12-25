# First cached Bazel build on Linux

Run Forge on IPv4 loopback with synthetic inputs. You’ll build a small
Bazel workspace, verify that a fresh build fetched its results from
Forge, then repeat the check after restarting the cache.

Use a trusted Linux host with Rust and the locked Cargo dependencies
already available, plus standalone Bazel 7.6.1 on `PATH`. Use fresh
shells without inherited `FORGE_*` settings. Run as an unprivileged user
with access to the checkout and enough space for a small Bazel workspace.

## 1. Start the cache

From the repository root, build the service and evidence helper. Use an
empty private directory and four unused loopback ports. If you change the
example ports, use the same choices throughout the guide.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --offline \
  --manifest-path native/service/Cargo.toml \
  --target-dir "$PWD/native/service/target" \
  --bin forge-service --example bazel-evidence &&
service="$PWD/native/service/target/debug/forge-service" &&
umask 077 &&
root=$(mktemp -d /tmp/forge-first.XXXXXXXX) &&
printf 'Cache root %s\n' "$root" &&
FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=0 \
  "$service" local-cluster "$root" 19092 19101 19102 19103
```

Keep this terminal open. Wait for the address line
`127.0.0.1:19092 inventory=127.0.0.1:PORT`. Save the cache root and use the
actual port printed after `inventory=` for the dashboard. Bazel uses port
19092. The launcher manages one router and three owners. Writes use the
default three acknowledgements.

## 2. Verify a remote hit

In a second terminal at the repository root, check that `bazel --version`
prints `bazel 7.6.1`. Create the trial workspace once.

```sh
evidence="$PWD/native/service/target/debug/examples/bazel-evidence"
umask 077
trial=$(mktemp -d /tmp/forge-first-bazel.XXXXXXXX) &&
printf 'Bazel trial %s\n' "$trial" &&
"$evidence" fixture "$trial"
```

Keep this shell open for the restart check. Run the cold and warm phases
with distinct output bases. The helper checks Bazel's execution log and
independently compares each materialized bundle with the fixture inputs.

```sh
build_phase() (
  phase=$1
  shift
  upload=--noremote_upload_local_results
  if [ "$phase" = cold ]; then upload=--remote_upload_local_results; fi
  cd "$trial/fixture" || exit 1
  test ! -e "$trial/$phase" && test ! -e "$trial/$phase.json" || exit 1
  bazel --ignore_all_rc_files --batch --host_jvm_args=-Xmx512m \
    --output_user_root="$trial/user" --output_base="$trial/$phase" build \
    --noenable_bzlmod --repository_disable_download --noshow_progress --color=no \
    --jobs=1 --remote_max_connections=1 --noexperimental_remote_cache_async \
    --remote_cache=grpc://127.0.0.1:19092 --remote_download_outputs=all "$upload" \
    --execution_log_json_file="$trial/$phase.json" //:all \
    >"$trial/$phase.log" 2>&1 || {
    tail -n 50 "$trial/$phase.log"
    exit 1
  }
  "$evidence" verify "$trial" "$phase" "$@"
)

build_phase cold admin.bundle isolated.bundle shop.bundle &&
build_phase warm
```

Expect `cold: 0 remote hits, 3 local executions` and
`warm: 3 remote hits, 0 local executions`. Each phase reports the size and
SHA-256 of all three bundles. The warm phase uses a fresh output base and
cannot use local action state from the cold phase. Only the cold build may
upload results, so warm and restart checks cannot repopulate a missing entry.
If a check fails, keep the printed trial directory and inspect the phase's `.log` and
`.json` files.

## 3. Inspect cache status

Open `http://127.0.0.1:PORT/` on the same host. Replace `PORT` with the
inventory port from readiness. The CAS page shows observed indexed
copies, and `/actions` lists action digests. Paste the 64-character hash of
a bundle printed by the warm phase into **SHA-256 digest** and select
**Look up**. On this fresh cluster all three owners should say **Indexed**.
To repeat the check in JSON, visit `/api/lookup?hash=H` on the same address,
replacing `H` with that hash. These are metadata observations.
The Bazel check above verifies the bytes the client received.
[Dashboard guide](CLUSTER_DASHBOARD.md)

For an endpoint and identity check, run this in a third terminal at the
repository root and paste the cache root printed at startup.

```sh
service="$PWD/native/service/target/debug/forge-service"
printf 'Paste the cache root and press Enter\n'
IFS= read -r root && test -n "$root" &&
  "$service" cluster-health "$root/actions"
```

Expect a single group with status `full` and three responding members.
[Health guide](HEALTH.md)

## 4. Restart the same cache

Press Ctrl+C in the launcher terminal and wait for it to exit. Preserve the
cache root and its four stores. In that terminal, reopen the same root
with the same router port and ordered owner ports.

```sh
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=0 \
  "$service" local-cluster "$root" 19092 19101 19102 19103
```

Wait for readiness again. The dashboard port may change. In the Bazel
terminal, run a third build with another empty output base.

```sh
build_phase post-reopen
```

Expect `post-reopen: 3 remote hits, 0 local executions` and the same
bundle sizes and digests. If strict reopen fails, preserve the original
stores for diagnosis. [Volume recovery](VOLUME_RECOVERY.md)

Stop the launcher with Ctrl+C when finished. Keep both temporary roots
if you want to inspect the stores or keep the build evidence. This trial
covers a planned process restart on one trusted host. Host failure,
power loss and sustained workload behavior need separate evidence.
[Production requirements](PRODUCTION.md)
