# Large objects on a fixed cluster

The standard Linux build can serve a loopback profile with one action
authority and fixed triples of dedicated owners. It serves SHA-256
blobs up to 128 MiB (134,217,728 bytes) via ByteStream in the default
instance. Batch calls
retain the 3 MiB aggregate limit. The ActionCache still allows at most
64 MiB of distinct output dependency bytes per action. Large objects
that exceed that limit can be stored and read directly through CAS.

## Start a new placement

Use the explicit `cluster ACTION_DIR PORT P1,P2,P3 ...` command with
at least one triple. Supply 1, 2, 4 or 8 triples of distinct nonzero
loopback owner ports. Keep owner, router and optional inventory ports
distinct.

Use fresh private directories for the owners and the action store.
Give the action authority its own existing, absolute scratch directory
with exclusive use. The scratch filesystem must support `O_TMPFILE`
and read-only reopening via `/proc/self/fd`. Start the owners before
the router. Run each command below as a separate supervised process
on a disposable Linux host or guest, with the paths rooted in your
private test directory.

```sh
FORGE_LARGE_BLOBS=1 FORGE_REQUIRE_EXISTING_STORE=0 forge-service "$OWNER1" 19101
FORGE_LARGE_BLOBS=1 FORGE_REQUIRE_EXISTING_STORE=0 forge-service "$OWNER2" 19102
FORGE_LARGE_BLOBS=1 FORGE_REQUIRE_EXISTING_STORE=0 forge-service "$OWNER3" 19103

FORGE_CLUSTER_SPOOL_DIR="$SCRATCH" FORGE_MIRROR_ACKS=3 \
  FORGE_REQUIRE_EXISTING_STORE=0 forge-service cluster "$ACTIONS" 19000 19101,19102,19103
```

Keep `FORGE_LARGE_BLOBS` on the owners only. Keep owner retention,
owner tracking, prefill source and local replica verification disabled.
On the authority, leave `FORGE_CLUSTER_READ_FALLBACK` unset or set it
to `0`. The `1` early-fallback setting is incompatible with this
profile. The profile requires three acknowledgements and streamed
verification. Use it only with the fixed `cluster` authority. The
ordinary cluster profile, `cluster-current`, edges, shared-catalog
routers, growth, and maintenance workflows do not support this
placement.

## Inspect large CAS metadata

To enable the fixed authority's loopback CAS dashboard, add
`FORGE_LARGE_INVENTORY=1` to each owner's large-profile startup command.
Add `FORGE_CLUSTER_DASHBOARD=1` and `FORGE_INVENTORY_PORT=18080` to the
authority command, using a free port distinct from the gRPC ports.
Request `/api/cluster?group=0` on that HTTP listener.

The dashboard accepts objects through 128 MiB from profile-confirmed,
pinned owner pages. An unreachable owner supplies unknown copy status.
A mismatched profile or malformed response fails the page. Listing
uses index metadata. Check exact bytes through ByteStream for content
integrity. Keep `FORGE_PREFILL_SOURCE` disabled and leave RAM and
transfer configuration at the limits described below.

## Capacity and failure behavior

- Budget **two anonymous scratch files of up to 128 MiB each** per
  authority, shared by large reads and uploads. Each owner has its own
  two-file staging allowance in addition to its durable payload quota.
  A full authority spool carries 2,048 SHA-256 block digests, or
  **64 KiB of digests per file**. Budget for replay buffers, protocol
  buffers, filesystem page cache and index memory as well. The scratch
  allowance bounds logical file space. It does not reserve filesystem
  blocks or cap process memory.
- A large read reserves scratch before dispatch to a pinned owner.
  If scratch capacity is occupied, the router refuses with
  `RESOURCE_EXHAUSTED`. Even a short range requires a whole-object
  fetch and an exact length, SHA-256 and successful terminal status
  before replay. The router can try another pinned owner during the
  fetch, within the original deadline. Local scratch failure stops the
  request. If the response fails during replay, discard it and issue a
  fresh read.
- A large upload is staged and authenticated before forwarding to the
  selected triple. The router requires all three exact
  acknowledgements. Every authority scratch replay verifies the full
  intersecting file-aligned 64 KiB block before releasing any bytes
  from that block. A bad block or short scratch read stops the transfer
  with an error even if a verified prefix has already been sent. A
  failed or disconnected upload can leave copies on some owners. Once the triple
  is healthy, check `QueryWriteStatus` or retry the immutable upload
  from offset zero.
- Cancellation can skip queued file work. Running I/O retains its
  scratch reservation and transfer permit until it returns. An owner
  verification worker already waiting for the store lock retains its
  storage slot and transfer permit until it can check cancellation after
  acquiring the lock. If verification has begun, it can stop between
  manifest entries or digest inputs, including repeated extents. The
  owner opens a successful response after full verification.

## Reopen and verify

Stop the original processes and verify the intended mounts before
restarting. Preserve each owner's `payload.v1.seg`, `index.large.v1.redb`
and member identity. Keep the action directory intact, including its
placement, membership and action database. Restart the owners on the
same ports and the authority with the same ordered triples and profile
settings, changing `FORGE_REQUIRE_EXISTING_STORE` to `1` on all four
processes in the example. Strict reopen checks the saved placement and
requires the original large-owner identities and capabilities. Inspect
the startup error and restore the intended owner or mount if a pin or
volume check fails.

After reopen, check exact bytes and terminal status for known
acknowledged objects through the authority and directly on all three
owners in each object's triple. Check recorded action results as well.
See [volume recovery](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store)
and the [dedicated owner limits](LARGE_OBJECTS.md#capacity-and-transfer-cost).

Run the focused checks from the repository root on Linux.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_router_policy --test large_cluster --test large_cluster_action
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service spool
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service replay_
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service scratch_cancel
```

See the [large-authority verification commands](VERIFICATION.md#large-object-authorities)
for the interrupted owner write and both owner read cancellation regressions.

## Run the serial ceiling tests

Use a disposable Linux guest with 3 GiB of RAM, four vCPUs and a fresh
768 MiB ext4 data image. Keep the boot filesystem, binaries, build
output and logs on separate storage. Mount the data volume with
`noatime` and confirm its identity and `O_TMPFILE` support. A
zero-reserved-percent format on the disposable image can leave more
space available to an unprivileged test user.

With one request active, the fixture sends the 128 MiB object serially
to three owners. Near completion of the third commit, allow for three
128 MiB segment copies, one 128 MiB authority spool and one 128 MiB
owner staging file. That is **640 MiB of live logical file bytes**,
before indexes and filesystem overhead. Later reads need a whole
128 MiB authority spool, even for the short range. The strict reopen
reuses the original three payload files. The owner-loss variant also
stores a 37-byte RAM control on each owner, adding 111 logical bytes
plus allocation overhead. It processes one large request at a time.

Set `TMPDIR` to an existing private directory on the mounted data
volume. Before launch, check at least 704 MiB (720,896 KiB) available
to the test user with `df -Pk "$TMPDIR"`. This leaves a 64 MiB
allowance above the modeled peak. If the check fails, enlarge the
disposable volume. A raw image's capacity alone does not give the
available space. Run only this test with no concurrent tests or other
writers on the data mount.

The router has eight seconds per owner fetch within a 25-second read
deadline. Its three serial upload replays share one 25-second
post-staging deadline. Record timeout failures separately from
out-of-space failures. Use these exact test names from the candidate
checkout with a fresh test image. The historical results below retain
their original source revisions.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster large_cluster_accepts_exactly_128_mib -- --ignored --exact --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster outage::exact_128_mib_read_recovers_from_owner_loss -- --ignored --exact --test-threads=1
```

The second command interrupts a real owner after the relay forwarded
a partial response. It requires the same request to return all 128 MiB
from a verified survivor, a failed fresh read with all owners down and
a successful small RAM read during that outage. After strict reopen of
one owner, it verifies all 128 MiB again. The ordinary Linux suite uses
the same sequence with a 16 MiB + 37 byte blob. Record results by size
and scenario. Timing from the healthy ceiling fixture does not measure
failover or storage amplification.

Record the mount, free blocks before and during the run, the guest's
`MemAvailable` and the router and owner `VmHWM` separately. Anonymous
scratch files consume blocks while open and are absent from directory
listings. Samples can miss a short peak. The RAM figure provisions
this guest trial. It is separate from the heap, transport buffers,
redb and filesystem cache used during the test.

The concurrent maximum is different. With two slots on each of the
four processes, scratch allowances alone total 1 GiB. Adding the
ceiling fixture's three configured 256 MiB owner segment quotas
gives 1,792 MiB before action storage, indexes and filesystem headroom.
Use separate volumes or a larger data image for that experiment.

### Observed ceiling checks

Both exact 128 MiB checks passed and the guests exited zero. Each run
used one ARM64 Linux 7.3.9-0-virt guest on the same physical host, with
four vCPUs, 3 GiB configured RAM and a fresh 768 MiB ext4 data image
mounted `noatime`. The kernel reported 2,979,816 KiB of memory and
`df -h` showed `722.9M` available before each test. Both runs used the
same service binary.

The healthy check at `06df6b88` verified all three copies after strict
restart. At `21e2527c` the test killed the selected owner after a partial
relay response. The same request verified all 128 MiB from a survivor.
With every owner down, a new large read failed before opening a stream
while the 37-byte RAM hit succeeded. Strict reopen of the original
selected owner restored a full verified 128 MiB read. These runs
exercise process loss on one host and leave peak resource use, physical
disk writes and power-loss recovery unmeasured.

### Isolate space pressure

Keep the ceiling test separate from pressure injection. For a router
scratch failure trial, put scratch on its own disposable ext4 mount
and leave all owner volumes and the action index unpressured. Seed and
verify an exact 128 MiB object before pressure. Enable loopback metrics
with `FORGE_INVENTORY_PORT=0`. Between requests use a
fixture-owned filler file on the scratch mount, sync it and recheck
free blocks. Leave about 64 MiB available to the router user so the
full-object scratch fetch exceeds available space even for a range.
Use an unprivileged router and a filesystem without reserved blocks
available to that user. Expect `RESOURCE_EXHAUSTED` before any response
bytes. Across the three peers the read-attempt delta must be one and
the verified-selection delta must be zero. Truncate only the filler,
sync and retry the same read.
Check the exact result, clean terminal status and released scratch space
with all original owners still pinned.

If an owner segment append instead hit `ENOSPC`, restore space on the
original owner volume before strict reopen. A failed append fences
further writes. Reopen can verify the committed prefix and discard an
unpublished suffix. With the full triple back, query the original
upload, retry incomplete data from offset zero and verify the bytes on
all three owners. See the [existing full disk drill](VOLUME_RECOVERY.md#full-disk-drill)
for the standard Store recovery procedure. The ceiling test runs
without deliberate space pressure.

These checks cover a single physical failure domain. See
[production requirements](PRODUCTION.md) for independent host and disk
failure, concurrency and resource measurements.
