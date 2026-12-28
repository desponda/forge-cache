# First cached Bazel build on Linux

[Start a persistent cache](#use-a-persistent-cache) to try Kiln with one
target from your Bazel project. If a cache is already running, go straight
to [the hit check](#cache-a-build-from-your-project). To try a fixture
without changing your project, [run the disposable trial](#try-kiln).

## Use a persistent cache

Use an unprivileged account on a trusted Linux host with Cargo,
Rust 1.89 or newer and a native C toolchain. From the repository root,
choose a new directory on persistent local storage. Do not use tmpfs or an
ephemeral mount if the cache must survive a host reboot. For independently
managed team owners on replaceable disks, see the
[ephemeral owner-storage guide](EPHEMERAL_STORAGE.md).

```sh
./try-forge --new-cache "$HOME/forge-cache-data"
```

The launcher builds the release service with one Cargo job. The parent
directory must already exist and the cache path must be unused. The
launcher reserves loopback ports 19092 and 19101–19103 before claiming
the cache directory. If a startup fails after the directory is created,
preserve it and follow the
[volume recovery guide](VOLUME_RECOVERY.md).

Wait for `127.0.0.1:19092 inventory=127.0.0.1:PORT`. Keep the launcher
running and use the separate inventory address to open the dashboard.
Run the hit check in a second shell.

This profile uses two acknowledgements with repair and 32 MiB of
second-hit RAM caching. A verified hot blob can outlive owner eviction.
For custom settings, see the [direct launcher](LOCAL_CLUSTER.md).
[Launcher settings](NATIVE_CONFIG.md#supervised-local-cluster) ·
[Rehearsal results](VERIFICATION.md#persistent-launcher-with-a-real-client)

## Cache a build from your project

Open a shell in your Bazel workspace on the same host as the running
cache. Use Bazel 7.6.1 and one small cacheable target you can build locally.
Choose a nonempty regular file the target produces under its workspace
output link, `bazel-bin/` for this check. Standard cache files are limited to
16 MiB. Copy the `service=` line from the launcher and set `inventory` to
the address printed after `inventory=`. Both the executable and output
paths can be absolute and contain spaces.

```sh
service='/absolute/path/to/forge-service'
target='//path/to:target'
output='bazel-bin/path/to/output'
endpoint=grpc://127.0.0.1:19092
inventory=127.0.0.1:19093  # replace with the printed inventory address
check=$(mktemp -d) && check=$(cd "$check" && pwd -P) || exit 1
```

Paste these functions into that shell. They use Kiln's default instance
and identity encoding even if your Bazel configuration selects a named
instance or compression. Each build gets a fresh base and its own log.
These builds request the standard `bazel-bin/` link even if your
workspace usually disables or renames it. The check only reads files
that resolve inside the current build's fresh base.

<!-- project-hit-commands -->
```sh
proof_build() (
  phase=$1
  shift
  base="$check/$phase"
  if [ -e "$base" ] || [ -L "$base" ]; then
    printf 'Proof output base already exists: %s\n' "$base" >&2
    exit 1
  fi
  "${BAZEL:-bazel}" --batch --output_base="$base" build --remote_cache="$endpoint" \
    --remote_instance_name= --noremote_cache_compression \
    --remote_executor= --disk_cache= --noexperimental_remote_cache_async \
    --experimental_convenience_symlinks=normal --symlink_prefix=bazel- \
    --remote_download_outputs=all --execution_log_json_file="$check/$phase.json" \
    "$@" -- "$target"
)

proof_output() (
  path=$(realpath -- "$output") || exit 1
  case $path in
    "$check/$1/"*)
      if [ -f "$path" ] && [ -s "$path" ]; then printf '%s\n' "$path"; exit 0; fi ;;
  esac
  printf 'Expected a nonempty file from the %s output base: %s\n' "$1" "$output" >&2
  exit 1
)

proof_hit() (
  phase=$1
  [ -n "${seed_output:-}" ] || { printf 'Run the seed build first.\n' >&2; exit 1; }
  proof_build "$phase" --remote_accept_cached --noremote_upload_local_results || exit
  hit_output=$(proof_output "$phase") || exit
  "$service" explain "$check/seed.json" "$check/$phase.json" >"$check/$phase.report" || exit
  sed -n '1,4p' "$check/$phase.report"
  if ! sed -n '2p' "$check/$phase.report" | grep -Eq \
    '^After outcomes \| remote hits: [1-9][0-9]* \| disk hits: 0 \| local executions: 0 \| remote executions: 0 \| unknown outcomes: 0$'; then
    printf 'Expected remote hits with zero executions, disk hits or unknown outcomes. See %s\n' \
      "$check/$phase.report" >&2
    exit 1
  fi
  cmp -s -- "$seed_output" "$hit_output" || { printf 'Output bytes differ from the seed build.\n' >&2; exit 1; }
  digest=$(sha256sum <"$hit_output") || exit
  printf 'Confirm selected digest in inventory: http://%s/lookup?hash=%s\n' "$inventory" "${digest%% *}"
)
```

Seed the cache with a clean local build and wait for uploads to finish.

```sh
proof_build seed --noremote_accept_cached --remote_upload_local_results &&
  seed_output=$(proof_output seed)
```

After the seed succeeds, verify the same target and settings from a
fresh output base. Uploads are disabled on this build.

```sh
proof_hit warm
```

The report confirms remote hits for the build's recorded actions. The
byte comparison confirms the selected output matches the seed build.
Bazel can also generate files internally without recording a spawn.

Open the printed URL to complete the file check. Require the matching
digest and size (`wc -c <"$output"`), with at least one owner marked
**Indexed**. If the page shows no matching entry, select an output of a
cacheable action and repeat the check with fresh output bases. If the
lookup is unavailable, retry it after the owners recover. Inventory confirms
index presence at lookup time. Per-file download provenance requires
separate evidence.
[Diagnose a miss](CACHE_DIAGNOSIS.md) · [Read the dashboard](CLUSTER_DASHBOARD.md#read-a-page)

## Reopen and check a remote hit

Pause client writes. Press Ctrl-C in the launcher terminal and wait for it
to exit. Preserve the original cache root and reopen it from the
repository root.

```sh
./try-forge --resume-cache "$HOME/forge-cache-data"
```

After readiness, update `inventory` to the newly printed address in the
project shell and run `proof_hit reopened`. The reuse check uses another
fresh output base and uploads stay disabled. Confirm the digest again at
the printed inventory URL. Keep logs and output digests
private. If strict reopen refuses the root, preserve it and follow the
[volume recovery guide](VOLUME_RECOVERY.md).

## Build without Kiln

If the trial is your only cache configuration, stop the launcher with
Ctrl-C and wait for it to exit. Leave the cache directory intact. In the
same project shell, build into a fresh output base with the cache endpoint
cleared. This check leaves your Bazel configuration files untouched.

```sh
endpoint= proof_build no-cache --noremote_accept_cached --noremote_upload_local_results &&
  local_output=$(proof_output no-cache) &&
  cmp -- "$seed_output" "$local_output" &&
  "$service" explain "$check/seed.json" "$check/no-cache.json" >"$check/no-cache.report" &&
  sed -n '2p' "$check/no-cache.report" |
    grep -E '^After outcomes \| remote hits: 0 \| disk hits: 0 \| local executions: [1-9][0-9]* \| remote executions: 0 \| unknown outcomes: 0$'
```

The command should show local execution and the selected file should
match the seed. For normal builds, remove only the Kiln flags you added.
If you switched an existing cache endpoint, restore its prior settings
and use the [route-back check](CACHE_MIGRATION.md#qualify-a-canary-and-rehearse-rollback).

## Move to the team cache

For one listener backed by two workers and a shared catalog, provision
fresh state on the trusted Linux host. Start the
[standard team](TEAM_CACHE.md#start-from-source) for files through 16 MiB,
or [install the large profile](TEAM_CACHE.md#install-the-large-profile)
for files through 128 MiB. Both serve `grpc://127.0.0.1:19000`. Keep your
original cache until a fresh build records a warm hit at the new endpoint.
Use the [standard workspace check](TEAM_CACHE.md#attach-and-verify-a-workspace)
or the [large strict-restart check](#verify-an-installed-large-team-cache).

Use [team inventory](QUORUM_INVENTORY.md) for catalog receipts and
`./team-cache summary` for headroom before appending a
[standard triple](TEAM_CACHE.md#add-three-owners-without-stopping-the-pool)
or a [large triple](TEAM_CACHE.md#append-a-large-owner-triple).

## Try Kiln

<a name="try-forge-cache"></a>

From the repository root on a trusted Linux host with Cargo, Rust 1.89 or
newer, a native C toolchain and standalone Bazel 7.6.1, run as an
unprivileged user.

```sh
./try-forge
```

Set `BAZEL` to the absolute binary path if Bazel is elsewhere. With the locked
Rust dependencies already cached, use `CARGO_NET_OFFLINE=true ./try-forge`.
Set `TMPDIR` to an existing writable directory if you need a different scratch
filesystem.

Watch stderr for prerequisite checks, the release build, and the start
of the Bazel trial. Cargo builds with one job and reuses its output on
subsequent runs. The first verified hits appear on the `warm` row.

The trial uses disposable loopback stores and a fresh Bazel output base for
each phase. Look for six remote hits on the warm build and four remote hits
with two local executions after the edit during an owner outage. It checks
live replacement, expansion, strict reopen and verified RAM hits. A successful
run ends with `Verified the build and all 24 assigned copies on one Linux host.`
The full command passed from a clean source archive in an ARM64 Linux
guest on ext4. It removes its scratch tree on ordinary exit. A forced
stop can leave trial processes or files behind.
[Trial results and first-hit timing](VERIFICATION.md#combined-bazel-recovery-trial) ·
[Production requirements](PRODUCTION.md)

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

## Verify an installed large team cache

[Install the large team profile](TEAM_CACHE.md#install-the-large-profile)
from a fresh service account using the systemd user kit. Wait for `grpc://127.0.0.1:19000` and a
successful status check. In your Bazel workspace, choose a target that
builds with RC files disabled and has one recorded action producing a
regular file over 16 MiB and at most 128 MiB. Use its path within the
configured `bazel-bin` directory.

```sh
target='//path/to:target'
output_rel='path/to/output'
service="$HOME/.local/bin/forge-service"
bazel_bin=${BAZEL:-bazel}
umask 077
check=$(mktemp -d) && check=$(cd "$check" && pwd -P) || exit 1

build_check() (
  phase=$1
  shift
  if [ -e "$check/$phase" ] || [ -L "$check/$phase" ]; then
    printf 'Output base already exists for %s\n' "$phase" >&2
    exit 1
  fi
  phase_bazel() {
    "$bazel_bin" --ignore_all_rc_files --batch --output_user_root="$check/$phase-user" \
      --output_base="$check/$phase" "$@"
  }
  phase_bazel build --remote_cache=grpc://127.0.0.1:19000 \
    --disk_cache= --remote_executor= --remote_instance_name= \
    --noremote_cache_compression --noexperimental_remote_cache_async \
    --remote_download_outputs=all --execution_log_json_file="$check/$phase.json" \
    "$@" -- "$target" || exit 1
  output_dir=$(phase_bazel info bazel-bin) || exit 1
  output=$(realpath -- "$output_dir/$output_rel") || exit 1
  case $output in "$check/$phase/"*) ;; *) exit 1 ;; esac
  [ -f "$output" ] || exit 1
  size=$(stat -c %s -- "$output") || exit 1
  [ "$size" -gt 16777216 ] && [ "$size" -le 134217728 ] || exit 1
  digest=$(sha256sum <"$output") || exit 1
  printf '%s %s\n' "${digest%% *}" "$size" >"$check/$phase.digest"
)
build_check cold --noremote_accept_cached --remote_upload_local_results
```

After the cold build succeeds, quiesce client writes and follow the
[full stop and strict restart](TEAM_CACHE.md#install-the-large-profile).
In the workspace shell, use a new output base with uploads disabled.

```sh
build_check reopened --remote_accept_cached --noremote_upload_local_results &&
  cmp "$check/cold.digest" "$check/reopened.digest" &&
  read -r hash size <"$check/reopened.digest" &&
  "$service" explain "$check/cold.json" "$check/reopened.json" &&
  "$service" explain --output "$hash" "$size" "$check/cold.json" "$check/reopened.json"
```

Require exactly one recorded action in each log, with one local execution
on the cold build and one remote hit after reopen. The digest-selected
report must match the producer across both logs and show
`"output_changed":false`. This ties the hit to the selected file.

## Cache a project with large file outputs

Use the opt-in large cache on a trusted Linux host as an unprivileged
user. From the checkout, run `./try-forge --new-large-cache DIR SPOOL`.
Stop any standard cache launcher on the same ports first and keep its
original directory. Start the large profile with a fresh cache root.
`DIR` must be absent and its parent must exist. `SPOOL` must be an
existing private scratch directory outside the cache tree. Use an empty
directory dedicated to the launcher.
Either path can be absolute or relative to the shell's current directory.
Use a real directory for the spool, with no symlink at the final path
component. The owner and scratch filesystems need `O_TMPFILE` and
read-only reopen through `/proc/self/fd`.

For a disposable first build, set `TEST_VOLUME` to an existing writable
directory on the intended filesystem. Use a persistent filesystem if you
intend to resume after a host reboot; tmpfs and ephemeral mounts are only
disposable test storage. Keep the printed paths for resume.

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
Run the [project hit check](#cache-a-build-from-your-project) with the
large router and inventory addresses. Use the large file as the selected
output.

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

If Bazel reports a cache refusal, open **Capacity** at the printed inventory
address. Check each owner's remaining byte, object and part quotas and
look for **Write fenced**. A partial report leaves missing samples unknown.
The launcher defaults to a 1 GiB byte quota per owner. Separately check
free blocks with `df -h -- "$cache" "$spool"` and free inodes with
`df -i -- "$cache" "$spool"`. Scratch sits outside the owner quota, and the
two router scratch slots can be busy even with free disk space. See the
[capacity dashboard](CLUSTER_DASHBOARD.md#read-capacity) and the
[direct supervisor settings](NATIVE_CONFIG.md#supervised-local-cluster)
for custom quotas.

This setup uses one loopback host and one local action authority. Use the
[team guide](TEAM_CACHE.md) for the separate shared-catalog profile.
For independently managed owners on replaceable disks, read the
[ephemeral owner-storage guide](EPHEMERAL_STORAGE.md) before provisioning.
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
After readiness, update the inventory address and run `proof_hit reopened`
from the project shell.
