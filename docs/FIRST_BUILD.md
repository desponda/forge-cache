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

## Build three Rust tools

Use the same checkout and standalone Bazel. Install Bash, GNU coreutils,
a native Rust toolchain and a C linker on `/usr/bin:/bin`. Reserve 1 GiB of
free executable scratch in addition to the Cargo build. Use a scratch
path without spaces for Bazel.

```sh
./try-forge --rust-workspace
```

This trial takes one of three disposable storage processes offline
**before** any builds. The local action store stays up. Two copies are
required for a write. Bazel builds the capacity model, the placement
model and the disk counter tool, runs their tests and combines reports.
Each build uses a fresh output base. Only the cold build and the edit
can upload results.

| Phase | Remote hits | Local actions | What to check |
| --- | ---: | ---: | --- |
| Cold | 0 | 13 | All three tools compile and their tests pass. |
| Warm | 13 | 0 | Every output matches the first build. |
| Edit a disk counter | 11 | 2 | Only the disk report and the combined report change. |
| Repeat | 13 | 0 | Every output matches the edited build. |

The runner requires a nonempty repair queue, reopens the same owner and
waits for zero pending repairs. It checks each of the 13 final output
paths directly against each of three distinct owner identities. The three
test markers share content, so 39 direct reads do not imply 39 distinct
stored objects. A successful run removes the scratch tree. To retain
execution logs and verify them later, use the
[workspace fixture](../test/team-workspace/README.md) on a disposable
team service.

## Use a persistent cache

The shortest path to a persistent cache is a fresh directory on a
trusted local Linux filesystem. From the Forge checkout, as an
unprivileged user with Cargo, rustc and a C toolchain, run

```sh
./try-forge --new-cache "$HOME/forge-cache-data"
```

The launcher builds only the release service with one Cargo job. It
does not look for or run Bazel. The parent directory must exist. The
service reserves loopback ports 19092 and 19101–19103 before claiming
the new directory. If a port is occupied, free it and rerun the command.
An existing leaf, even an empty directory or a link, is refused. After
a later startup failure, preserve any files and follow the
[volume recovery guide](VOLUME_RECOVERY.md).

Wait for a line beginning `127.0.0.1:19092 inventory=`. Open the
[dashboard](CLUSTER_DASHBOARD.md) at `http://` followed by the exact
inventory address. Keep this metadata private. The port can change
after a restart.

In another terminal, start in your Bazel workspace. Set `target` to a
cacheable target. The example uses Bazel 7.6.1, synchronous uploads
and fresh output bases for each run.

```sh
target=//:target
endpoint=grpc://127.0.0.1:19092
check=$(mktemp -d) || exit 1
bazel --batch --output_base="$check/cold" build --remote_cache="$endpoint" \
  --noexperimental_remote_cache_async --remote_download_outputs=all "$target"
bazel --batch --output_base="$check/warm" build --remote_cache="$endpoint" \
  --noremote_upload_local_results --remote_download_outputs=all "$target"
```

Look for a remote cache hit on the second build. Save the digest of
an output to check its three copies in the dashboard. Press Ctrl-C
in the first terminal, wait for shutdown and restart there.

```sh
./try-forge --resume-cache "$HOME/forge-cache-data"
```

After readiness, run this in the original workspace terminal.

```sh
bazel --batch --output_base="$check/reopened" build --remote_cache="$endpoint" \
  --noremote_upload_local_results --remote_download_outputs=all "$target"
```

Check the output digest again. The router RAM starts empty. The
on-disk stores retain their original identities. Resume refuses to
initialize a missing or incomplete root. Do not run the new-cache
command on the old path.

This convenience profile uses two acknowledgements with repair and
a second-hit 32 MiB RAM cache. A verified hot blob can outlive owner
eviction. The direct launcher below uses all three acknowledgements
and defaults to no RAM. Use it for custom settings or when eviction
must revoke access immediately. [Launcher settings](NATIVE_CONFIG.md#supervised-local-cluster) ·
[Rehearsal results](VERIFICATION.md#persistent-launcher-with-a-real-client)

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

## Cache a project with large file outputs

Use the opt-in large cache on a trusted Linux host as an unprivileged
user. From the checkout, run `./try-forge --new-large-cache DIR SPOOL`.
`DIR` must be absent and its parent must exist. `SPOOL` must be an
existing, empty, private scratch directory outside the cache tree.
Either path can be absolute or relative to the shell's current directory.
Use a real directory for the spool, with no symlink at the final path
component. The owner and scratch filesystems need `O_TMPFILE` and
read-only reopen through `/proc/self/fd`.

For a disposable first build, set `TEST_VOLUME` to an existing writable
directory on the intended filesystem. Keep the printed paths for resume.

```sh
umask 077
test_root=$(mktemp -d "${TEST_VOLUME:?set TEST_VOLUME}/forge-large.XXXXXXXX") || exit 1
cache="$test_root/cache"
spool="$test_root/spool"
mkdir "$spool" || exit 1
printf 'Cache %s\nSpool %s\n' "$cache" "$spool"
./try-forge --new-large-cache "$cache" "$spool"
```

Wait for the router's readiness line. Leave the launcher running and
use its printed gRPC address in your Bazel project. With standalone Bazel
7.6.1, choose a cacheable target that writes a file larger than 16 MiB.
Reuse the two Bazel invocations in the [cold and warm build check](#cache-a-build-from-your-project)
with the large router address, distinct output bases, full output
downloads and uploads disabled on the warm build. Save the cold output's
SHA-256 and confirm the warm log reports a remote hit with identical
materialized bytes. If inspecting the dashboard, use the inventory address
printed by the launcher. Its copy observations describe indexed metadata.

ByteStream accepts files up to **128 MiB** with SHA-256 and identity
encoding in the default instance. Batch calls retain the **3 MiB**
aggregate limit. A large action can reference at most **192 MiB** of
distinct CAS dependencies, including its files, logs and supported
directory dependencies. Within that total, distinct stdout and stderr
digests have a combined **64 MiB** limit. The authority verifies every
dependency on all three pinned owners before publishing an action, even
when two acknowledgements and durable repair debt suffice for a CAS write.
Budget 256 MiB for authority scratch, plus [owner staging, durable copies
and index growth](LARGE_OBJECTS.md#capacity-and-transfer-cost).

This setup uses one loopback host and one local action authority. Use the
[team guide](TEAM_CACHE.md) for the separate shared-catalog profile.
Large volumes must retain their profile on reopen. For
[online growth](LARGE_CLUSTER.md#append-a-triple-while-serving), keep the
launcher running and start the new large owners separately. Use the
authority's acknowledgement policy and its current committed generation.
The launcher continues to supervise the original triple. You manage
the appended owners and their volumes separately.

Pause writes, press Ctrl+C and wait for the launcher to exit. Preserve
the original cache root, role stores, mount identities and scratch path.
If you appended a triple, strictly reopen those external owners on their
committed ports first. From the checkout, run
`./try-forge --resume-large-cache DIR SPOOL` with the original paths.

```sh
./try-forge --resume-large-cache "$cache" "$spool"
```

The launcher reopens the original triple and the authority loads the
committed placement. If strict reopen refuses, preserve the data and use
the [large-cluster recovery procedure](LARGE_CLUSTER.md#reopen-and-verify).
After readiness, [repeat the upload-disabled check](#reopen-and-check-a-remote-hit)
from the project shell. Require remote hits and the saved output digest.
