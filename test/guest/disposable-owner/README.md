# Build through permanent owner volume loss

This Linux acceptance test exercises a Bazel upload while a cache owner is
missing and another while the replacement rebuilds. It runs twelve builds
against two long-lived loopback routers on one machine. Use a disposable
guest. One guest and five disks still share a physical failure domain.

## Prepare the guest

Use an unprivileged account, Bash, GNU coreutils, `findmnt`, procfs,
`etcd` and `etcdctl` 3.7.5, standalone Bazel 7.6.1, and a release build of
`forge-service` that supports `FORGE_LARGE_ACTION_ACKS=2` on a shared large
router. The degraded publication phase requires that opt-in. Reserve
loopback ports 2379–2384, 19000–19001 and 19101–19103. Start with no other
listeners or clients.

Provision five writable ext4 filesystems. Pass canonical absolute paths
to private directories owned by the test account with mode `0700`.

| Directory | Purpose | Disk used in the trial |
| --- | --- | --- |
| `STABLE` | Evidence, all Bazel state, three voter stores, router and coordinator scratch | 4 GiB |
| `OWNER1`, `OWNER2`, `OWNER3` | Empty subdirectories below distinct mount points | 512 MiB each |
| `SPARE` | A separate empty subdirectory on the replacement volume | 512 MiB |

Bound the stable filesystem separately. It holds actor logs for the duration
of the run. Each voter has a 256 MiB backend quota plus WAL and snapshot
space. Each owner has a 256 MiB payload quota plus index and staging space.
Allow for up to 256 MiB of scratch per router and 128 MiB for replacement.
These are fixture allowances. Size an actual deployment from measurements.

**Arrange an external supervisor in the guest mount namespace first.**
The runner prints its unique evidence directory under `STABLE`. After it
kills the original second owner, it creates an empty regular file named
`cut-ready` there. At that point the supervisor must withdraw the original
second filesystem within 35 seconds. Check its provisioned mount and device
identity before unmounting. Leave it absent until the guest exits. Keep all
other filesystems in place. Never detach a host volume. The runner itself
does no device administration and rejects a directory rename as a substitute
for filesystem loss.

## Run the test

```sh
checkout=/path/to/forge-cache
forge=/path/to/forge-service
bazel=/path/to/bazel-7.6.1
etcd=/path/to/etcd
etcdctl=/path/to/etcdctl
stable=/mnt/pilot-evidence/forge
owner1=/mnt/pilot-owner1/forge
owner2=/mnt/pilot-owner2/forge
owner3=/mnt/pilot-owner3/forge
spare=/mnt/pilot-spare/forge

timeout --signal=TERM --kill-after=25s 750s \
  "$checkout/test/guest/disposable-owner/run.sh" --disposable \
  "$forge" "$bazel" "$etcd" "$etcdctl" \
  "$stable" "$owner1" "$owner2" "$owner3" "$spare"
```

Preserve the evidence directory and the supervisor's withdrawal record.
Use the process exit status as well as the final line. A failed, interrupted
or timed-out run establishes no recovery result. Inspect its actor logs,
status and inventories. A repeat needs fresh owner and spare directories.

## Optional guest device I/O capture

Set `FORGE_BUILD_IO=1` on the **runner invocation**. If your launcher
clears its environment, pass the setting after `env -i`. Leave it unset
for a run without capture. Keep the same external supervisor and
`cut-ready` mount-withdrawal procedure.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_BUILD_IO=1 \
  timeout --signal=TERM --kill-after=25s 750s \
  "$checkout/test/guest/disposable-owner/run.sh" --disposable \
  "$forge" "$bazel" "$etcd" "$etcdctl" \
  "$stable" "$owner1" "$owner2" "$owner3" "$spare"
```

The runner samples guest block counters around the same twelve builds and
writes `build-io.tsv` to the printed evidence directory. Keep the raw file
with the runner exit status and withdrawal record. Use successful runs
with complete captures for comparison. See the [device I/O guide](../../../docs/BAZEL_DEVICE_IO.md)
for decoding the receipt, coverage between builds, and exclusions.
The counters include other activity on the measured devices, such as
repair and delayed writeback.

## What counts as a pass

The two routers use the same catalog and keep RAM caching disabled.
Router 19000 opts into large action publication on two acknowledgements.
Router 19001 requires all three owners for a new action. Each build has a
new output base and a unique execution log. Every expected hit disables
uploads and requires the seed's action identity, one remote hit, no local
execution and exact materialized bytes. The `explain --output` report also
matches each seed and its first hit to the exact action hash and size in
the catalog. Each build command runs once. Internal Bazel RPC retries are
not counted.

| Phase | Builds | Required observations |
| --- | ---: | --- |
| Warm | 2 | Publish the original artifact and hit through the other router. |
| Original disk absent | 2 | Publish a 16 MiB + 6 byte output on the survivors. The other router serves a hit. The exact sealed repair tickets and receipt creation revisions remain accounted for. |
| Rebuilding | 2 | Publish a third action through the strict router. Hit it on 19000. Both operations fit between observations of the same rebuilding slot, placement and worker revision. |
| Only the replacement online | 3 | Read all three outputs again with both survivors stopped. |
| Cold reopen | 3 | Strictly reopen the voter and owner stores, hit the large result, then stop both survivors again. Read the rebuild-time and large outputs on the replacement alone. |

The replacement coordinator uses `FORGE_PREFILL_MIB_PER_SECOND=1` to space
object starts. This makes a claimed rebuild long enough to observe. It does
not cap instantaneous wire traffic. The trial checks progress inside the
rebuild window, without requiring simultaneous I/O on a single object.
A slow client that misses this window fails the trial.

In the ARM64 Linux run the rebuild started with six receipts and two
actions. Three repair obligations drained. The replacement verified all six
original receipts. The new action raised the inventory to nine receipts and
three actions, preserved across cold reopen. The terminal line was

```text
FORGE_DISPOSABLE_OWNER_PASS generation=2 builds=12 hits=9 repairs=0
```

The test covers an unmounted guest filesystem and a new member identity.
It leaves actual machine failure, power loss, provider lifecycle, sustained
load and physical device traffic for separate qualification.
