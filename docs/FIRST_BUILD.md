# First cached Bazel build on Linux

## Try Forge Cache

From the repository root on a trusted Linux host with Rust 1.89 or newer
and standalone Bazel 7.6.1, run as an unprivileged user.

```sh
./try-forge
```

Set `BAZEL` to the absolute binary path if Bazel is elsewhere. With the locked
Rust dependencies already cached, use `CARGO_NET_OFFLINE=true ./try-forge`.
Set `TMPDIR` to an existing writable directory if you need a different scratch
filesystem.

The trial uses disposable loopback stores and a fresh Bazel output base for
each phase. Look for six remote hits on the warm build and four remote hits
with two local executions after the edit during an owner outage. It checks
live replacement, expansion, strict reopen and verified RAM hits. A successful
run ends with `Verified the build and all 24 assigned copies on one Linux host.`
The full command passed from a clean source archive in an ARM64 Linux guest
on ext4. It cleans up its scratch tree on ordinary exit. A forced stop can leave trial processes or
files behind. [Trial results](VERIFICATION.md#combined-bazel-recovery-trial) · [Production requirements](PRODUCTION.md)

## Cache a build from your project

Keep a separate cache on a persistent local filesystem. From the checkout,
reuse the release binary built by the trial and its `CARGO_TARGET_DIR`. Use
a shell without inherited `FORGE_*` settings. The example creates a new
private root and uses four free loopback ports. Keep the root and the ordered
ports for restart.

```sh
host=$(rustc -vV | sed -n 's/^host: //p')
target=$(CDPATH= cd -- "${CARGO_TARGET_DIR:-native/service/target}" && pwd -P) || exit 1
service="$target/$host/release/forge-service"
test -x "$service" || exit 1
umask 077
root="$HOME/.local/state/forge-cache/my-project"
mkdir -p "${root%/*}" && mkdir "$root" || exit 1
printf 'Service %s\nCache root %s\n' "$service" "$root"
FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=0 \
  "$service" local-cluster "$root" 19092 19101 19102 19103
```

Keep this terminal open. Wait for `127.0.0.1:19092 inventory=127.0.0.1:PORT`.
The launcher supervises a router and three owners with three required write
acknowledgements. The inventory port comes from the address it prints.
[Launcher settings and limits](LOCAL_CLUSTER.md)

In another terminal, go to your Bazel project and replace `//:target` with a
small, cacheable target that builds file outputs. Set `service` to the absolute
binary path printed by the launcher command. Use the same target and project
build settings for each check.

```sh
service=/absolute/path/to/forge-service
bazel_bin=${BAZEL:-bazel}
endpoint=grpc://127.0.0.1:19092
umask 077
check=$(mktemp -d "${TMPDIR:-/tmp}/forge-project.XXXXXXXX") || exit 1
"$bazel_bin" --batch --output_base="$check/seed" build --remote_cache="$endpoint" \
  --remote_upload_local_results --noexperimental_remote_cache_async \
  --remote_download_outputs=all \
  --execution_log_json_file="$check/cold.json" //:target
```

After the build, save a nonempty file output's `sha256sum`. Open the printed
inventory address on the same host and look up that digest to see indexed copies.
`/actions` lists action digests, and `/api/lookup?hash=H` returns the copy
observations in JSON. In another shell, set `service` and `root` to the
printed paths and run `"$service" cluster-health "$root/actions"` to check
the three owner identities. Expect `full`.
[Dashboard](CLUSTER_DASHBOARD.md) · [Health](HEALTH.md)

After the cold build exits successfully, run a warm build with a fresh output
base and uploads disabled. Compare the logs only after a successful warm
build. Expect remote hits for the cacheable actions you seeded.

```sh
"$bazel_bin" --batch --output_base="$check/warm" build --remote_cache="$endpoint" \
  --noremote_upload_local_results --remote_download_outputs=all \
  --execution_log_json_file="$check/warm.json" //:target &&
"$service" explain "$check/cold.json" "$check/warm.json"
```

## Reopen and check a remote hit

Pause client writes. Press Ctrl+C in the launcher terminal and wait for it to
exit. Preserve the entire root, including `actions` and `owner-1` through
`owner-3`. Verify the original mount and restart with the same binary, settings,
router port and ordered owner ports. If strict reopen refuses, keep the
original stores and follow the recovery procedure. [Volume recovery](VOLUME_RECOVERY.md)

```sh
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=0 \
  "$service" local-cluster "$root" 19092 19101 19102 19103
```

After readiness, return to the project shell. Use the log from a successful
warm build. Use a fresh output base and disable uploads so the check cannot
repopulate the cache.

```sh
"$bazel_bin" --batch --output_base="$check/reopen" build --remote_cache="$endpoint" \
  --noremote_upload_local_results --remote_download_outputs=all \
  --execution_log_json_file="$check/reopen.json" //:target &&
"$service" explain "$check/warm.json" "$check/reopen.json"
```

Check the after-build remote hit count and compare materialized outputs with
their saved digests before resuming client writes. The dashboard port may
change after restart. Keep the execution logs and comparison private.
[Diagnose a miss](CACHE_DIAGNOSIS.md)
