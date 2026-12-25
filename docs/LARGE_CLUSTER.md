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
  before replay. The router can try another pinned owner after an
  owner failure. Local scratch failure stops the request.
- A large upload is staged and authenticated before forwarding to the
  selected triple. The router requires all three exact
  acknowledgements. Every authority scratch replay verifies the full
  intersecting file-aligned 64 KiB block before releasing any bytes
  from that block. A bad block or short scratch read stops the transfer
  with an error even if a verified prefix has already been sent. A
  failed or disconnected upload can leave copies on some owners. Once the triple
  is healthy, check `QueryWriteStatus` or retry the immutable upload
  from offset zero.
- Scratch is disposable. A cancelled waiter can skip queued work, while
  an in-progress filesystem operation keeps its scratch and transfer
  charge through completion.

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

Run the exact-limit case on an isolated ext4 test volume with space for
all three copies, indexes and scratch. Set `TMPDIR` to a private
directory on that volume.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster large_cluster_accepts_exactly_128_mib -- --ignored --exact
```

These checks cover a single physical failure domain. See
[production requirements](PRODUCTION.md) for independent host and disk
failure, concurrency and resource measurements.
