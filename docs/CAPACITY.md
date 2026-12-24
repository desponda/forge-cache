# Native owner capacity

Set `FORGE_INVENTORY_PORT=0` when starting a native owner to bind the inventory to an ephemeral IPv4 loopback port. Open the address printed after `inventory=` in the startup line. The dashboard and JSON endpoints use the existing trusted-local access model. Any local process can query them. Keep the listener private.

## Admission limits

The dashboard reports the effective values at this owner. These environment variables are set at startup.

| Setting | Default | Used capacity |
| --- | --- | --- |
| `FORGE_MAX_BYTES` | 1 GiB | Segment reservation plus live encoded action result bytes |
| `FORGE_MAX_OBJECTS` | 65,536 | Indexed CAS objects plus action entries |
| `FORGE_MAX_PARTS` | 262,144 | CAS manifest entries, including repeats and shared references, plus one per action entry |

The empty CAS blob has no stored entry. A verified duplicate CAS put uses no additional capacity. An action overwrite preserves the slot charges and replaces the encoded byte charge. All three limits apply independently. Remaining capacity is the difference between each configured limit and its current use. An upload also depends on the request limits, available extents, retention policy and storage health.

The byte charge reconciles in two steps.

- Committed segment end equals indexed unique chunk bytes plus gaps below that end.
- Admission bytes used equals committed segment end plus the unpublished tail reservation and encoded action result bytes.

The tail reservation can exceed the apparent file length after a partial write. When a later append publishes an end beyond an abandoned suffix, those abandoned bytes become part of the gap charge. The gap charge is an aggregate. Placement depends on bounded search, alignment, usable contiguous space and retention decisions.

## Readings and collection

Use `GET /api/capacity` for a single machine-readable sample. For example, substitute the actual inventory address in this command.

    curl --fail --silent --show-error http://127.0.0.1:9093/api/capacity

The endpoint encodes quantities as decimal strings to preserve exact integer values. Each `admission.bytes`, `admission.objects` and `admission.parts` has `limit`, `used` and `remaining`. `admission.segmentWritable` is false when the segment has fenced writes pending recovery. The `counts` and `charges` sections describe the slot and byte charges at one index revision. The capacity endpoint releases its read transaction after collecting that summary and leaves the active inventory cursor intact. `/metrics` continues to serve the existing process counters.

`observedFileLengths.segmentBytes` and `observedFileLengths.indexBytes` measure the apparent lengths of `payload.v1.seg` and `index.v1.redb` at the owner's store paths. `observedStorage.segment` and `observedStorage.index` report two further measurements for each path.

| Field | Measurement |
| --- | --- |
| `allocatedBytes` | File blocks reported by the OS, multiplied by 512 bytes. An apparent length may include sparse regions. Shared extents, compression and filesystem metadata can affect how these values relate to device usage. |
| `filesystemAvailableBytes` | On Linux, `statvfs` available blocks for unprivileged users multiplied by the fragment size. Each value describes the filesystem backing the corresponding path. The two paths can refer to the same pool. The reading can change with other activity and does not reserve capacity for the owner. |

`observedStorage.totalAllocatedBytes` sums the two allocated-byte readings and is `null` when either is unavailable. The combined observation covers the segment and index files. Shared extents can be counted more than once by filesystem block accounting. Admission quota and filesystem availability remain separate figures.

Each unavailable or unsupported reading is `null`. A decimal string of `"0"` is a measured zero. The readings can race with writes and are collected immediately before the logical state. Index size includes redb overhead and can grow while a snapshot pins old pages. Action results already reside in the index file. Use the observed filesystem space to monitor volume pressure. Admission uses the configured quotas and the charges above.

`GET /api/inventory` includes the same data under `capacity` alongside the existing `totals`. Legacy `totals.segmentBytes` is the committed end. All continuation pages carry the original accounting and file sample. Refresh to see changes. The cursor remains single-use and expires after 30 seconds. HTTP 410 signals a cursor that is stale or unavailable. On HTTP 503, retry after a short delay. On HTTP 500, check the owner's health and logs. An uncertain commit rejects new inventory reads and triggers the existing owner shutdown path.

Opening a sample uses a fixed set of index metadata lookups and reads the in-memory charges under the store read lock. Capacity polling opens zero inventory ranges. An inventory snapshot with both tables opens one CAS range and one action range on the same revision as its summary. The remaining metadata lookups can still need index I/O. End-to-end latency and foreground impact under write load remain unmeasured.

Each sample makes one file metadata lookup and, on Linux, up to one filesystem space query per file path outside the store lock. The dashboard shares one sampling slot across new snapshots and capacity polls. A continuation carries the original observations without another filesystem query. The startup occupancy scan or existing ownership audit supplies the initial unique byte count. The owner maintains that count through committed mutations. See the [inventory design](decisions/0004-rust-reapi.md#local-inventory) for scan limits and the [production requirements](PRODUCTION.md) for the remaining physical quota and recovery gates.

## Verification

On Linux, use the locked build and dependencies from a clean checkout with the Linux `stat` command available for the independent filesystem measurements.

    cargo test --locked --manifest-path native/service/Cargo.toml store::inventory::tests
    cargo build --locked --release --manifest-path native/service/Cargo.toml
    npm ci --ignore-scripts
    node scripts/native-capacity.mjs native/service/target/release/forge-service

The Rust fixture counts range construction for empty and populated stores. The wire fixture checks that capacity polls follow writes while an open inventory cursor retains its earlier summary. The fixtures also compare fixed-size data against the logical charges and independently check file lengths, per-file and combined allocations, and Linux available space. A synthetic segment tail and a synthetic file at the observed index path exercise the difference between apparent length and allocation on sparse-capable filesystems. A byte-identical index copy also goes through reopen and record verification. These are single-owner checks at small scale. Physical occupancy under sustained churn and behavior at real volume exhaustion still need measurement.
