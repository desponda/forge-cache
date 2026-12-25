# Routed quorum load workload

`quorum-load` submits deterministic 4 KiB objects through two loopback
routers and checks exact responses. Its evidence is limited to routed
REAPI observations. An ordinary cluster can pass. Both endpoints must
advertise SHA-256, support the offered batch size and lack the direct
storage-owner header. These capabilities leave the backend identity
unverified. A routed missing result can mask bytes already staged on an
owner without a visible catalog receipt.

## Prepare a fresh disposable run

1. Start with a fresh disposable metadata namespace and empty owner stores
   on isolated local infrastructure. Set the expected replication policy.
   Confirm separately that both specified router processes use the same
   intended quorum catalog, placement and owner pins and that the owners
   are healthy. Keep unrelated writers and maintenance out of the run.
2. Reserve the fixture range of IDs starting at `FIRST` for this single run.
   Use a new namespace and stores for each fresh comparison. If any stores
   are reused, check the generated digests directly on every owner and
   check the catalog separately before attributing any write success to
   new placement. The workload's routed preflight cannot replace these checks.
3. Save the JSON and separately check the catalog receipts and exact payloads
   on each expected owner. When the first write wave confirms every item,
   audit the complete offered range. Partial reports give counts per router,
   so use an independent per-digest ledger to attribute individual outcomes.
   Report physical occupancy or writes only with separate storage evidence.
   Logical byte totals can include duplicate data.

```sh
CARGO_BUILD_JOBS=1 cargo build --release --offline --locked \
  --manifest-path native/service/Cargo.toml --example quorum-load
native/service/target/release/examples/quorum-load "$PORT_A" "$PORT_B" 100000 256 4
```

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

## Read the report

- Before any write, both routers must list every requested digest and size
  exactly once as missing. Wrong sizes, duplicate or unexpected digests,
  omissions, and RPC failures abort the preflight.
- The report keeps its v1 field names. `evidence` records the routed scope
  and the unverified backend, owner-store freshness and physical uniqueness.
  `fresh_write` means the first routed write after the missing observation.
  `fresh_cross_read` checks every exact acknowledgement on the other
  router before replay, with exact digests, sizes, bytes and identity
  compression. The replay sends one duplicate write per acknowledged
  object through that other router. `duplicate_cross_read` checks
  every original acknowledgement through the first writer even if replay
  refused some items.
- A run can pass with partial acknowledgements. Both routers must make
  progress in both write waves and the two read waves must verify all original
  acknowledgements. Compare `all_confirmed`, offered and confirmed counts,
  per-RPC and per-item statuses, and items without a verdict alongside latency.
  The workload does not retry refused writes. Malformed replies, wrong
  member diagnostics, unexpected refusal codes and failed follow-up reads
  fail the run. Allowed write pressure statuses are `ABORTED`,
  `UNAVAILABLE`, `DEADLINE_EXCEEDED` and `RESOURCE_EXHAUSTED`. A write with
  no complete verdict may have committed, and unacknowledged items
  are outside the readback set.
- Runs that reach the report return one JSON line, with exit 0 for
  `passed: true` and exit 1 for `passed: false`. Argument, setup,
  preflight and overall deadline failures exit 1 with a diagnostic.
  An aborted run can leave committed writes. Use a fresh disposable
  fixture for a comparable rerun.

The workload uses 2–8 client lanes and one sequential RPC stream per lane.
Each wave starts the lanes together, with one shared client channel per router.
The count is at least the lane count and at most 4,096, for at most 16 MiB of
generated data. The preflight uses up to 64 keys per call. Read and write
batches contain up to 16 objects and the client caps each encoded or decoded
CAS message at 96 KiB. Connect, RPC and run deadlines are 4, 10 and 180 seconds,
respectively. Reported percentiles use nearest-ranked RPC duration samples
within each timed wave and include refusals.
