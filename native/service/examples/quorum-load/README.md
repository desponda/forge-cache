# Routed quorum load workload

`receipts` and `singletons` publish deterministic 4 KiB CAS objects through
two or more independent loopback routers sharing one quorum catalog.
Both audit the catalog and cross-read exact bytes. Each timed
`BatchUpdateBlobs` RPC carries up to 16 objects in `receipts` mode and
exactly one in `singletons` mode. Either mode can share commit work inside
the service. Both read back in batches of up to 16.

## Run a fresh arm in a Linux guest

Use the [Rust pressure launcher](../quorum-pressure/README.md) to start
three voters, two routers and two triples of owners. It checks healthy
runs, records partial failures, and can stop and restore an owner. It
expects independent stores for every invocation. Use the same launcher
and workload against each service version.

For an existing disposable catalog, run the driver directly.

`quorum-load {receipts|singletons} FORGE CONFIG ACKS FIRST COUNT CLIENTS PORT_A PORT_B [PORT_C [PORT_D]]`.
Use absolute `FORGE` and `CONFIG` paths, distinct nonzero loopback router
ports, ACK policy 2 or 3 matching enrollment, clients 1, 4 or 16, and a
count between the client count and 4,096. The unsigned 64-bit ID range
must fit without overflow. Each client uses independent write and read
channels and has one RPC in flight. Contiguous disjoint ID ranges are assigned to routers
round-robin and cross-read through the next router. The connect, RPC and
overall deadlines are 4, 10 and 180 seconds. The driver caps CAS messages
at 96 KiB and reads catalog pages of at most 64 receipts.

## Interpret pressure, readback and reconciliation

The driver requires an empty active catalog and an exact missing set from
every router before timed writes. It performs one synchronized write wave
with no write retries, then reconciles the offered hashes and sizes
against a complete receipt inventory at a fixed catalog revision. The
post-write status must agree with that inventory. The concurrent
`cross_read` checks the union of acknowledged and cataloged IDs, including
objects that committed without a confirmed reply.

- Read `write.clients[].rpc.rpc_statuses` and `item_statuses` separately.
  A valid non-OK RPC leaves its items without a verdict. It does not prove
  the write failed to commit. A complete reply can include refused items
  even when its RPC status is OK. The recognized write pressure codes are
  `ABORTED`, `UNAVAILABLE`, `DEADLINE_EXCEEDED` and `RESOURCE_EXHAUSTED`.
  A malformed or incomplete unary response and a pinned member mismatch
  are fatal. An acknowledgement requires a matching item in a complete,
  successful gRPC response.
- `rpc_resource_exhausted_by_router` groups RPC-level refusals by contacted
  router port and by recognized status detail. `grpc_admission` can come
  from the router or a forwarded owner response. An unrecognized detail
  is `other`. Use owner-side evidence to attribute origin.
- Compare `acknowledged_items`, `catalog.committed_items`,
  `verified_items` and the three discrepancy lists
  `acked_without_receipt`, `committed_without_ack`, and
  `committed_without_verified_bytes`. A catalog audit error leaves
  `catalog` null and identifies the error in `catalog_error`. The
  concurrent readback then covers acknowledged IDs.
- `reconciliation` is a separate read-only pass over unresolved IDs. It
  uses the same opposite router, verifies the same exact digest, size,
  compression and bytes, and runs at most one RPC at a time. Each unresolved
  key is offered at most once. The pass leaves one second of the overall
  deadline for reporting. Its `verified_items` counts newly verified
  keys. Check `not_attempted_items`, per-client statuses and
  `unreconciled_keys` for anything still missing proof.
- Exit 0 requires every offered item to be acknowledged, cataloged and
  verified in the concurrent wave, zero repair tickets and no fatal
  observations. A recorded failed wave exits 1 even if reconciliation
  verifies every previously unresolved key. Setup, preflight and deadline
  errors can exit 1 without a JSON report. Preserve both output streams and
  the exit status. A rerun needs fresh stores and a fresh catalog.

## Compare measured phases

Use `write.elapsed_ns` for the synchronized write interval and
`cross_read.elapsed_ns` for the concurrent read interval. In each phase
retain the RPC count and nearest-rank p50, p95 and p99 from `rpc_ns`.
Samples include refusals. Compare timings alongside completions and
refusals. `wall_ns` includes setup, catalog audit and concurrent readback
inside the workload, before the separate reconciliation time.

Check `rpc_calls` against the sum of each client's planned calls. For
1,024 objects split evenly across 1, 4 or 16 clients, `singletons`
plans 1,024 write RPCs and `receipts` plans 64. Cross-read call counts
depend on the union of acknowledged and cataloged IDs per client.
The singleton report provides both phase plans in `rpc_plan`.
Compute useful write throughput from
`catalog.acknowledged_commit_bytes_per_second`, which counts only bytes
with both a timed acknowledgement and an audited receipt. These are
logical bytes. Router results and catalog receipts cannot establish
physical copies, device writes, or recovery across failure domains.

## Exact corpus

For each unsigned 64-bit ID from `FIRST` through `FIRST + COUNT - 1`, start
the buffer with the ASCII bytes `forge-quorum-load-v1`, one zero byte,
and the ID encoded as eight little-endian bytes. Use unsigned 64-bit
arithmetic for the generator below, with addition and multiplication
wrapping modulo 2⁶⁴ and logical right shifts.

```text
state = id XOR 0x08749f732a8da4ea
until at least 4096 bytes are available:
    state = state + 0x9e3779b97f4a7c15
    x = (state XOR (state >> 30)) * 0xbf58476d1ce4e5b9
    x = (x XOR (x >> 27)) * 0x94d049bb133111eb
    append eight little-endian bytes of (x XOR (x >> 31))
```

Use only the first 4,096 bytes. The REAPI digest is lowercase hexadecimal
SHA-256 over those bytes with `size_bytes=4096`. ID zero has digest
`7147816e2988029fb21b6b455bb4e9760286cd952f918664c7b762ddc6ec08fe`.
The workload checks that its requested IDs produce distinct digests.
This is logical fixture distinctness and establishes no physical uniqueness.

## Direct restored-owner check

`quorum-load verify-restored-owner PORT PIN FIRST COUNT` checks the group 0
subset of the same corpus for the [pressure launcher](../quorum-pressure/README.md#owner-outage).
Use the catalog's original 64-character lowercase owner pin and the
restored owner's loopback port. This is a read-only check for the initial
two equal groups. It requires at least one affected ID, checks digest,
size and exact bytes in batches of up to 16 without retries, and stops
within a 30-second deadline. A complete exit-0 receipt lists the verified
IDs and logical bytes separately from the measured load.

## Legacy routed replay

`quorum-load PORT_A PORT_B FIRST COUNT CLIENTS` runs the original routed
replay with 2–8 lanes and a shared channel per router. It checks the first
write, cross-reads, replays acknowledged writes as duplicates through the
other router, then cross-reads again. A partial write can pass if both
routers make progress and all original acknowledgements verify. An
ordinary cluster can pass this mode. Use a catalog-audited mode for the
quorum and capacity comparisons above.
