# Owner capacity, live growth estimate and offline eviction checks

Run from the repository root on Linux with the locked Cargo dependencies
cached, IPv4 loopback and writable temporary storage. The fixtures create
their own owners, router and stores. The sparse cases verify bytes and
accounting on the scratch filesystem without requiring a dedicated volume or
a minimum reduction in allocated blocks.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test owner_capacity \
  -- --test-threads=1 --show-output
```

The shared child supervisor bounds readiness and exit and owns cleanup on
unwind. Operator commands have a 20-second deadline and an 8 KiB limit per
output stream. Dashboard replies have a five-second deadline and a 128 KiB
limit. The tests check exact reports and contents as correctness evidence.

## Traceability

| Historical Node client | Existing Rust coverage | Cross-process checks in `owner_capacity` |
| --- | --- | --- |
| `native-capacity.mjs`, snapshot and quota | [Inventory unit tests](../native/service/src/inventory/tests.rs) cover revisions and late page workers. [Inventory expiry](../native/service/tests/inventory_expiry.rs) covers competing cursors, idle expiry and restart. [Store tests](../native/service/src/store/tests.rs) cover shared chunks and unpublished tails. | The dashboard requires no-store and returns 400 for a bad capacity query, 405 for POST and 403 for Origin. A 256 KiB repeated chunk and 33 one-byte objects distinguish manifests, parts, chunks and logical bytes. Duplicates leave the ledger unchanged. A write and action replacement exhaust the object and part budgets. The pinned next page retains the old totals, capacity and two-byte action. The consumed cursor returns 410. A four-byte tail remains charged after restart and makes the subsequent action growth fail while the original action and CAS contents survive. |
| Capacity, FIFO, sparse data and filesystem observations | [Volume pressure](../native/service/tests/volume_pressure.rs) checks charged quota and reserve failure integrity across reopen. The [pin verifier](CAPACITY.md#inventory-pin-lifetime) checks index blocks during live action churn. | A FIFO replacement preserves the 8,192-byte extent while reporting a 3,072-byte gap, verified readback and a durable miss after reopen. All-zero quota usage keeps the exact `u64::MAX` strings. A missing index path reports null lengths and allocation details for that index. An 8 MiB synthetic file at the path is sampled while the owner retains its original index. A byte-identical sparse index copy and a 16 MiB segment reopen and return the exact seed and cached action. The oracle uses file lengths, 512-byte block counts and a separate descriptor-based filesystem sample with exact fragment alignment and 16 MiB tolerance for concurrent writes elsewhere on the mount. |
| `native-estimate.mjs`, union and cursor | [Estimate unit tests](../native/service/src/frontend/cluster/estimate.rs) cover cursor scope, report arithmetic and single-page historical accounting. | Six owners return overlapping and disjoint portions of a 180-row and a 22-row seed. A full-sort rank oracle checks every public report field from the digest-ordered union, including empty and 128-row pages, smaller continuation limits, per-group row and byte counts, and three-copy totals. Altered tokens, weight or group changes, invalid limits and reordered membership must fail without stdout. An absent owner, different store on the same port and source with inventory disabled must fail. Restarting the correct owner must resume the original cursor. The per-owner readback and membership file remain unchanged before growth. |
| Growth estimate, stopped cutover and historical rows | [Repeated growth](../native/service/tests/repeated_growth.rs) checks placement history across reopen and member replacement. | The estimate predicts 95 moves and 11,380 bytes from group zero and 7 moves and 276 bytes from group one. Stopped growth must report 102 moved objects, 11,656 logical bytes and three copies. A stale cursor fails before any owner restarts. All three incoming owners return exactly the moved bytes and report misses for retained objects. Routed readback covers all 202 objects. A second estimate checks historical-only progress and the very next row, then walks the incoming group under the proposed layout. |

Linux CI runs `owner_capacity` in the service crate's default test suite.
The historical Node capacity and estimate clients remain available at
`4b8ebbf` for reproducing earlier results.

## Offline action eviction

Linux CI runs `reopen_action_eviction` in the service crate's default test
suite. The historical `scripts/native-evict.mjs` is available at `4b8ebbf`.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test reopen_action_eviction \
  -- --test-threads=1 --show-output
```

The Rust [eviction parity test](../native/service/tests/reopen_action_eviction.rs)
requires lock refusal for both preview and eviction while the owner is live.
Batch writes check every reply's status and digest. Presence and batch reads
check the ordered misses, per-item status, digest, identity compressor and
exact payload, including an empty payload for each miss. Action writes and
hits check the entire result.

Preview is read-only across strict reopen, with exact action
charges of 154 bytes for the retained action and 302 bytes across the three
victim-dependent actions. Two output paths in one result count as one
invalidation. Output-file, stdout and stderr results must each miss after
eviction, after CAS refill and after a strict restart with the victim present.
An unrelated action and its shared chunk remain readable throughout. The
fixture also checks no-op repeat eviction and exact truncation of 16 exclusive
bytes plus a six-byte unpublished tail, then strictly reopens once more to
verify the retained blob, action and invalidated results.

Readiness and each maintenance command retain their 10-second deadlines.
RPCs have five seconds for the complete response, down from the historical
10 seconds. The owner must exit successfully within the original three-second
SIGTERM grace period. The supervisor kills and reaps it if the grace period
expires or the fixture unwinds.

The [Store tests](../native/service/src/store/tests.rs) separately check the
exact preview plan, recomputation after a later admission, and the metadata
transaction's selective removal and retained reads across reopen. The wire
fixture checks the physical truncation and the REAPI dependency types.

The capacity checks describe observations on the fixture filesystem. The
estimate counts logical transfer and leaves persistent-device costs and
availability under sustained load to the [production gates](PRODUCTION.md).
