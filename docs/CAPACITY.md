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

All quantities in this endpoint are decimal strings so clients can read exact 64-bit values. Each `admission.bytes`, `admission.objects` and `admission.parts` has `limit`, `used` and `remaining`. `admission.segmentWritable` is false when the segment has fenced writes pending recovery. The `counts` and `charges` sections break down the slot and byte charges. These sections describe one store state. This endpoint leaves the active inventory cursor intact. `/metrics` continues to serve the existing process counters.

`observedFileLengths.segmentBytes` and `observedFileLengths.indexBytes` measure the apparent lengths of `payload.v1.seg` and `index.v1.redb` at the owner's store paths. The measurements use filesystem metadata immediately before collecting the logical state and can race with writes. A file that cannot be measured is reported as `null`. Index size includes redb overhead and can grow while a snapshot pins old pages. Action results already reside in the index file. Use these observations to track file growth and use filesystem tools such as `df` and `du` to check available space and allocated blocks. Other consumers, sparse regions and filesystem overhead affect volume usage independently of the logical limits.

`GET /api/inventory` includes the same data under `capacity` alongside the existing `totals`. Legacy `totals.segmentBytes` is the committed end. All continuation pages carry the original accounting and file sample. Refresh to see changes. The cursor remains single-use and expires after 30 seconds. HTTP 410 signals a cursor that is stale or unavailable. On HTTP 503, retry after a short delay. On HTTP 500, check the owner's health and logs. An uncertain commit rejects new inventory reads and triggers the existing owner shutdown path.

Opening a sample uses a bounded number of index metadata lookups and two filesystem metadata calls outside the store lock. The dashboard shares one sampling slot across new snapshots and capacity polls. A continuation uses the pinned revision without sampling files again. The startup occupancy scan or existing ownership audit supplies the initial unique byte count. The owner maintains that count through committed mutations. See the [inventory design](decisions/0004-rust-reapi.md#local-inventory) for scan limits and the [production requirements](PRODUCTION.md) for the remaining physical quota and recovery gates.

## Verification

On Linux, use the locked build and dependencies from a clean checkout.

    cargo test --locked --manifest-path native/service/Cargo.toml store::inventory::tests
    cargo build --locked --release --manifest-path native/service/Cargo.toml
    npm ci --ignore-scripts
    node scripts/native-capacity.mjs native/service/target/release/forge-service

The fixtures compare fixed-size data and filesystem lengths against the reported values. They cover repeated and shared chunks, duplicate writes, an action overwrite, rejection at capacity, an abandoned tail, FIFO gap reuse, cursor consistency after writes, an unavailable file measurement, restart and exact decimal limits. This is a single-owner check at small scale. Physical occupancy under sustained churn, timing impact of inspection and behavior at real volume exhaustion still need measurement.
