# Operating a large-object router

Use this profile for SHA-256 CAS objects up to **128 MiB** in the default
instance on a trusted Linux loopback installation. It uses one fixed
`cluster` authority and 1, 2, 4, or 8 triples of dedicated storage owners.
Each digest maps to one triple. The authority keeps the action index locally.
[Fixed-cluster startup recipe](LARGE_CLUSTER.md#start-a-new-placement)

## Set up the processes and filesystems

- Initialize each owner in its own fresh private directory with
  `FORGE_LARGE_BLOBS=1`. Leave retention, owner tracking, prefill, and local
  replica verification disabled. The large owner exposes its identity and
  capacity to the dedicated enrollment path. Keep its `index.large.v1.redb`
  and `payload.v1.seg` together on the intended volume.
- Start the owners first. Set `FORGE_CLUSTER_SPOOL_DIR` to an existing,
  absolute, private scratch directory separate from the action directory.
  Give each authority exclusive use of its scratch directory. The serving user
  needs `O_TMPFILE` support and read-only reopening through `/proc/self/fd`.
  Pass the exact ordered triples to `forge-service cluster ACTION_DIR PORT
  P1,P2,P3 ...`, set `FORGE_MIRROR_ACKS=3`, and leave local verification and
  early read fallback disabled. Keep `FORGE_LARGE_BLOBS` in the owner
  environments. Use this fixed-authority command for every restart.
- Size router scratch for **two 128 MiB files**, shared by large reads and
  writes. Budget **another two 128 MiB files per owner**, on that owner's
  store filesystem. A router and one triple sharing a filesystem can therefore
  charge up to **1 GiB of logical scratch space** in aggregate. Add each
  owner's durable payload quota, redb indexes, the router's local action
  store, filesystem overhead, and free-space headroom. Scratch limits are
  admission budgets. Leave room for protocol buffers and filesystem cache.
  [Dedicated owner quota and staging details](LARGE_OBJECTS.md#capacity-and-transfer-cost)

The profile is bound to its placement and pinned owner identities. Keep an
ordinary authority, edges, quorum routers, and growth or repair tooling on
their supported layouts. [Startup and placement restrictions](LARGE_CLUSTER.md#start-a-new-placement)

## Interpret client outcomes

| RPC | Behavior in this profile |
| --- | --- |
| `GetCapabilities` | Advertises the 128 MiB CAS object ceiling and 3 MiB aggregate batch limit. |
| ByteStream `Write` | Objects over 16 MiB use scratch. The router requires the exact declared length, digest, contiguous offsets, a finish frame, and a clean request end before replaying to the pinned triple. All three owners must acknowledge the exact committed size. |
| ByteStream `Read` | A large read, even for a short range, fetches and verifies a whole copy before sending bytes. It can try another pinned owner within the deadline. Scratch replay authenticates every intersecting 64 KiB block. Check terminal RPC status before accepting a response. |
| `QueryWriteStatus` and `FindMissingBlobs` | Check the pinned triple. A complete upload status requires all three owners. A missing copy is visible through presence checks, and an unavailable member can make either RPC fail. |
| `BatchUpdateBlobs` and `BatchReadBlobs` | Use these within the 3 MiB aggregate limit. Use ByteStream for larger payloads. |
| `UpdateActionResult` and `GetActionResult` | Action results use the local authority index. The limit is 64 MiB of distinct output dependency bytes, including stdout and stderr. Updates verify every required copy. Gets verify a readable copy of each dependency. |

If the router refuses with `RESOURCE_EXHAUSTED`, check active transfer and
scratch use first. Wait for an active replay to finish before retrying. A
cancelled RPC can leave an in-progress filesystem operation holding its
reservation until the operation exits. If there is a local scratch error,
check the mounted filesystem, space, inodes, and permissions. A scratch
error ends the read even when another owner is available.

During an owner outage, a read can succeed from a verified survivor, while
uploads to that triple can fail. After an interrupted upload, some owners
may already have committed the bytes. Restore the original triple and call
`QueryWriteStatus` with the original `uploads/<id>/blobs/<sha256>/<size>`
resource. If completion is absent, replay the same immutable payload from
offset zero. Use exact ByteStream readback when validating recovery.

## Reopen and verify

Stop the old processes and confirm that the intended volumes are mounted.
Keep all owner files and the authority's placement, membership, and action
database intact. Start the pinned owners on their original ports, then
restart the authority with the same ordered triples and profile settings.
Set `FORGE_REQUIRE_EXISTING_STORE=1` on both roles. Treat an identity or
capability mismatch as a failed reopen and restore the intended volume or
configuration. Scratch files are anonymous and disposable. A compatible
large-owner reopen can audit the committed prefix and recover an unpublished
suffix. [Volume verification and recovery](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store)

Before resuming writes, verify exact bytes and terminal status for known
acknowledged objects through the router and directly on each owner in the
assigned triple. Check known action results and their outputs.

Run the process tests and bounded scratch checks from the repository root
on Linux with the locked dependencies cached.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_router_policy --test large_cluster --test large_cluster_action
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service spool_pressure_refuses_before_owner_io_and_recovers
```

The process tests cover startup refusals, exact 16 MiB plus 37 byte readback
after restart, and rejection of action publication on replica corruption.
For the ignored 128 MiB boundary test, set `TMPDIR` to a private directory
on an isolated ext4 test volume sized for three copies, indexes, and scratch.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster large_cluster_accepts_exactly_128_mib -- --ignored --exact
```

These tests exercise one physical failure domain. Independent host, device,
and sustained-load evidence remains part of the [production gates](PRODUCTION.md).
