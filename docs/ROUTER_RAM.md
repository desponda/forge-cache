# Router RAM read cache

Use one budget per router to speed up repeated CAS reads across all its
shards, including shards added while serving. Turn it on only in a single
trusted domain where clients may keep reading already verified bytes after
storage eviction or an owner outage. **Leave it off for immediate revocation.**
To purge RAM, restart every caching process with the setting unset or zero.

For example, with six owners already running, start a local router with
64 MiB of resident payload, second-hit admission and a loopback metrics port.

```sh
FORGE_FRONTEND_RAM_BYTES=67108864 \
FORGE_FRONTEND_RAM_ADMISSION=second-hit \
FORGE_INVENTORY_PORT=0 \
forge-service cluster "$ACTION_DIR" 9092 9101,9102,9103 9201,9202,9203
```

The same settings apply to `cluster-current`, `cluster-edge`,
`cluster-live-edge` and `quorum-router`. Each process starts cold and has
its own budget. Storage
owners and action stores do not share the frontend budget. The
[single-upstream proxy](FRONTEND_RAM.md)
has a separate cache for ByteStream reads. Avoid an outer caching proxy
if you need the router to check a quorum receipt on every read.

## Disposable one-copy router and edge

For [one-copy layouts](DISPOSABLE_CACHE.md), enable these three RAM
settings only on the public read processes. Leave the byte budget unset
or zero to disable the cache. Choose the command matching your deployment
and use its existing paths and port. Both examples admit a blob after
two verified reads and keep miss coalescing off. The disposable processes
do not support `FORGE_INVENTORY_PORT` or expose the RAM metrics below.

```sh
FORGE_FRONTEND_RAM_BYTES=67108864 \
FORGE_FRONTEND_RAM_ADMISSION=second-hit \
FORGE_FRONTEND_RAM_COALESCE=0 \
"$FORGE" disposable-router "$AUTHORITY_DIR" "$PORT"

FORGE_FRONTEND_RAM_BYTES=67108864 \
FORGE_FRONTEND_RAM_ADMISSION=second-hit \
FORGE_FRONTEND_RAM_COALESCE=0 \
"$FORGE" disposable-edge "$MAP" "$PORT"
```

Use the same settings on standard and large `disposable-live-edge`
processes. After a clean opening miss, a rolling edge can fill from
an eligible earlier owner, including an intermediate placement.
All attempts share one deadline. An identity, integrity or terminal
stream error stops the fill. Activation preserves already verified
resident bytes. Overlapping cold reads share an unfinished fill only
if they selected the same complete ordered sequence of typed owner
pins. A later replacement of any selected owner changes that sequence.
A large edge uses the same 4 MiB admission limit as a standard edge and
the existing 3 MiB unary request bound. Keep its `--spool` directory for
large transfers.

Each edge starts cold with its own budget. RAM adds no owner copy or repair
path. Fully verified resident bytes can still serve
eligible CAS reads after their sole owner goes offline. Cold or nonresident
reads keep the profile's existing miss and outage behavior. The
[paired hot-read trial](DISPOSABLE_RAM.md) checks which calls reached
the owner before and during the timed workload.

## What may be served

A successful full ByteStream read or a verified item in BatchReadBlobs
can supply later batch, full and ranged reads. Only the default instance,
SHA-256 digest and matching length are eligible. A miss on a partial
range follows the ordinary proof path. Incomplete data, bad digests and
failed reads never count towards admission. An owner must return exactly
one successful terminal gRPC status. A batch also requires exactly one
response message. Valid fallback replicas can supply a fill. Writes do
not populate RAM.

The router validates the request and selects a routing view before
looking in RAM. A quorum router must still confirm publication. Missing
receipts and unavailable quorum remain visible even for warm data.
A ByteStream read of the canonical empty object on a quorum router needs
neither a catalog receipt nor a RAM entry. A following edge that must
delegate to the authority uses the authority's normal read behavior.
FindMissingBlobs, upload status, action validation, repair and migration
still use the authoritative paths. A hit cannot prove that any replica
exists, an action is usable, or a replacement is ready.

For a disposable router or edge, the RAM cache does not replace the
ActionCache's output-closure proof. A `GetActionResult` can still miss when
its assigned owner is unavailable even if some output bytes remain resident.

Standard one-copy edges and routers can also enable the
[five-second action download window](DISPOSABLE_CACHE.md#keep-outputs-for-immediate-download).
Downloads use that window first when both options are enabled. The window
has its own 64 MiB payload budget and does not fill this cache. Size the
process for both budgets plus in-flight work and protocol overhead.
After an action hit, a later eligible CAS download can use those bytes.

## Budget and observation

- `FORGE_FRONTEND_RAM_BYTES` defaults to zero and accepts up to
  268435456 bytes. One clock retains up to 4,096 objects, each at most
  4 MiB and no larger than the budget. Large-profile blobs above 4 MiB are
  never admitted. Placement snapshots share the clock.
- `FORGE_FRONTEND_RAM_ADMISSION` defaults to `first-hit`. With
  `second-hit`, up to 4,096 probation keys remember verified misses.
  Only a second verified fill for the same digest and length while the
  marker survives can retain bytes. Repeated positions in a single batch
  count once. The two APIs share probation.
- `FORGE_FRONTEND_RAM_COALESCE=1` lets overlapping eligible whole
  ByteStream misses share a verified fetch. Each reader still holds its
  transfer slot. The default is `0`. Both policy values are checked even
  when caching is off.
- The byte ceiling covers indexed payloads. Allow memory separately for
  clock metadata, transport buffers, proofs, in-flight calls and allocator
  overhead. Four transfers can keep evicted payloads alive. A batch copies
  admitted bytes out of the upstream reply. The usual eight unary slots,
  3 MiB total requested bytes per batch and per-position response charges
  still apply to hits. See [transport admission](decisions/0004-rust-reapi.md#transport-admission).
- On routers with an inventory listener, read `/metrics` on the printed
  inventory address. With RAM enabled the
  [mirror report](MIRROR_METRICS.md) also includes eight
  [RAM metrics](RAM_METRICS.md) once per process. Batch lookups and fills
  count distinct published keys. Eligible failed item outcomes count once
  when the batch completes. A whole RPC rejected before item processing
  contributes no per-item failure count. A busy RAM snapshot can return
  HTTP 503. Counters reset on restart.

## Shared-listener pool acceptance

Use local Linux builds of etcd and etcdctl and pass their absolute paths
to the focused real-voter test.

```sh
FORGE_TEST_ETCD="$ETCD" FORGE_TEST_ETCDCTL="$ETCDCTL" CARGO_BUILD_JOBS=1 \
  cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact \
  ram::quorum_pool_ram_serves_two_groups_without_owner_reads --nocapture --test-threads=1
```

The test uses two real owner triples with second-hit admission and a
small budget that fits exactly two fixture objects per worker. It
attributes reads to a worker through that worker's metrics, checks
both read APIs and compares payload-read counters on all reachable
owners. It forces an eviction in one worker, stops one owner per
group, and restarts the pool at the same address while they are still
down. Cold reads must fetch from the corresponding owner group. The
original stores reopen in strict mode and the test verifies exact
bytes on each assigned copy. The counters measure owner RPCs in this
fixture. They do not measure device reads or allocator overhead.

In the ARM64 Linux process fixture with etcd 3.7.5, the two workers
reported 16 verified hot-key hits between them. The unpressured
worker reported eight more hits while one owner in each group was
down. Neither hot sample increased any reachable owner's payload-read
counters. Restarting the pool reset both RAM caches and the two
cross-group cold reads each registered one owner ByteStream origin.

## Measurements

The release trial used two static edges on one local authority and two
three-owner groups. It does not measure the disposable one-copy profile.
Eight precomputed 128 KiB objects fit exactly in
1 MiB. Each edge had 16 open client connections. Every timed cell followed
two full reads per key and one four-item batch. The driver compared bytes
and checked the exact RAM hit delta. Each of three fresh Linux guest disks
ran four alternating pairs on one physical host. Medians below cover 12
cells per configuration. Rates include elapsed time for rejected calls.
Latency includes verified calls only.

The measured build predates the stricter owner trailer and unary response
checks. These affect reads that contact an owner. Repeat the comparison
on the deployment build before using the rates for capacity planning.

| Clients | Read | MiB/s off | MiB/s on | p99 ms off | p99 ms on | Refused off | Refused on |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 128 KiB | 701 | 2,136 | 1.148 | 0.412 | 0 | 0 |
| 4 | 4 KiB range | 32.4 | 201 | 0.804 | 0.142 | 0 | 0 |
| 4 | Four-item batch | 967 | 2,545 | 3.235 | 0.992 | 0 | 0 |
| 16 | 128 KiB | 741 | 2,429 | 2.506 | 1.387 | 17,320 | 0 |
| 16 | 4 KiB range | 32.5 | 306 | 1.784 | 0.415 | 18,571 | 0 |
| 16 | Four-item batch | 904 | 2,558 | 5.090 | 5.452 | 21,428 | 0 |

At four clients each row offered 6,144 calls per edge. At 16 clients each
offered 24,576. The uncached edge shed load heavily. Its successful-call
latency omits those refusals. The RAM edge took longer at the batch p99
under this load while completing every request. This is a hot-set test,
with no evidence of a speedup on cold storage, misses, mixed writes, or
independent machines. Whole-device traffic for the setup includes seeding
and cannot measure read amplification.

## Reproduce

The measured source was `429e5000b0c453bf2c630ae12f8a7b82f7535ae1`.
The release service SHA-256 was
`b8c84fd9ae83a12a7ab14d4efa25e4d048ddf17a74cf970449f5d5c31098a8bc`.
The client SHA-256 was
`b97553f48f8fbd237351553f42771387de59b4af3bd4b40c8ed6c5aa3a3667b8`.
The Linux ARM64 guest had four virtual CPUs, 3 GiB RAM and an isolated
ext4 volume mounted with `noatime`. Use a fresh private root for each
trial. Build the release executables on Linux.

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example router-hot
```

Put the release directory and its `examples` directory on the path.
For each run use a fresh `$ROOT` on the trial volume. Start a group of
processes as follows, waiting for each printed address before starting
the next dependent role. The loop launches six owners in the background.

```sh
mkdir "$ROOT"/authority
for port in 19001 19002 19003 19004 19005 19006; do
  mkdir "$ROOT/$port"
  forge-service "$ROOT/$port" "$port" &
done
```

After all six owners report ready, run the authority, each edge and then
the driver in separate terminals.

```sh
forge-service cluster "$ROOT/authority" 19100 19001,19002,19003 19004,19005,19006
FORGE_INVENTORY_PORT=19103 forge-service cluster-edge "$ROOT/authority" 19101 19100
FORGE_INVENTORY_PORT=19104 FORGE_FRONTEND_RAM_BYTES=1048576 \
  forge-service cluster-edge "$ROOT/authority" 19102 19100
router-hot 19101 19102 4 19104
```

Each run emits a workload record and 48 result rows. Check
`valid_measurement` and `complete` separately. Capacity refusals are
reported even if all completed replies were correct. Stop the edges, then
the authority, then the owners with SIGTERM and wait for their exits.
