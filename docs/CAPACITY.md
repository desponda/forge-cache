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

## When owner capacity is low

Separate remaining `admission.bytes`, `objects` and `parts` from sampled
filesystem availability: increasing an admission limit does not add disk
space. Reduce or pause writes when either is exhausted. Do not remove store
files by hand. For shared catalogs, use the [catalog report and next steps](QUORUM_CAPACITY.md#choose-a-supported-next-step).

For a local owner, [retention](decisions/0005-offline-eviction.md#opt-in-owner-retention)
is off by default and can turn writes into misses; opt in only when that
behavior is acceptable. After a segment I/O error, preserve both store
files, repair the device or free space outside the store, then follow
[owner recovery](OPERATIONS.md#rollout-and-failure-recovery) and audit any
charged tail before retrying.

## Readings and collection

Use `GET /api/capacity` for a single machine-readable sample. For example, substitute the actual inventory address in this command.

    curl --fail --silent --show-error http://127.0.0.1:9093/api/capacity

The endpoint encodes quantities as decimal strings to preserve exact integer values. Each `admission.bytes`, `admission.objects` and `admission.parts` has `limit`, `used` and `remaining`. `admission.segmentWritable` is false when the segment has fenced writes pending recovery. The `counts` and `charges` sections describe the slot and byte charges at one index revision. The capacity endpoint releases its read transaction after collecting that summary and leaves the active inventory cursor intact. `/metrics` continues to serve the existing process counters.

`observedFileLengths.segmentBytes` and `observedFileLengths.indexBytes` measure the apparent lengths of `payload.v1.seg` and `index.v1.redb`. Segment samples, newly created index samples, and Linux index samples from descriptor-pinned opens use independent observation handles tied to the opened files. If that binding fails, the affected sample is unknown. Ordinary strict standard reopen on Linux also binds the index when a verified procfs descriptor route is available. If the optional route is unavailable before opening the database, strict reopen uses the pathname and reports index observations as unknown. A detected identity mismatch refuses reopen, and an attempted database open is never retried through another path. Ordinary index opens outside these scopes can still sample by pathname. `observedStorage.segment` and `observedStorage.index` report two further measurements for each path.

| Field | Measurement |
| --- | --- |
| `allocatedBytes` | File blocks reported by the OS, multiplied by 512 bytes. An apparent length may include sparse regions. Shared extents, compression and filesystem metadata can affect how these values relate to device usage. |
| `filesystemAvailableBytes` | On Linux, `statvfs` available blocks for unprivileged users multiplied by the fragment size. Each value describes the filesystem backing the corresponding path. The two paths can refer to the same pool. The reading can change with other activity and does not reserve capacity for the owner. |

`observedStorage.totalAllocatedBytes` sums the two allocated-byte readings and is `null` when either is unavailable. The combined observation covers the segment and index files. Shared extents can be counted more than once by filesystem block accounting. Admission quota and filesystem availability remain separate figures.

Each unavailable or unsupported reading is `null`. A decimal string of `"0"` is a measured zero. The readings can race with writes and are collected immediately before the logical state. Index size includes redb overhead and can grow while a snapshot pins old pages. Action results already reside in the index file. Use the observed filesystem space to monitor volume pressure. Admission uses the configured quotas and the charges above.

`GET /api/inventory` includes the same data under `capacity` alongside the existing `totals`. Legacy `totals.segmentBytes` is the committed end. All continuation pages carry the original accounting and file sample. Refresh to see changes. On HTTP 500, check the owner's health and logs. An uncertain commit rejects new inventory reads and triggers the existing owner shutdown path.

Opening a sample uses a fixed set of index metadata lookups and reads the in-memory charges under the store read lock. Capacity polling opens zero inventory ranges. An inventory snapshot with both tables opens one CAS range and one action range on the same revision as its summary. The remaining metadata lookups can still need index I/O. End-to-end latency and foreground impact under write load remain unmeasured.

Each sample makes one metadata lookup and, on Linux, up to one filesystem space query per file outside the store lock. Bound observations use the same handle for both queries and hold no writer lock. The dashboard shares one sampling slot across new snapshots and capacity polls. A continuation carries the original observations without another filesystem query. The startup occupancy scan or existing ownership audit supplies the initial unique byte count. The owner maintains that count through committed mutations. See the [inventory design](decisions/0004-rust-reapi.md#local-inventory) for scan limits and the [production requirements](PRODUCTION.md) for the remaining physical quota and recovery gates.

## Committed local cluster

Run `forge-service cluster-capacity "$ACTION_DIR"` on the cluster host. For [a supervised cluster](LOCAL_CLUSTER.md), use `ACTION_DIR="$root/actions"`. The supervisor enables the pinned inventory service automatically, even with the dashboard disabled. On independently launched standard owners, set `FORGE_PREFILL_SOURCE=1` on each owner. The command reads the same committed placement and membership files as [cluster health](HEALTH.md) and can run with the router stopped. It holds the shared placement lock while it probes up to 24 local owners in parallel under one two-second network deadline. Quorum, guest links and large owners are outside this command's scope.

The report contains `generation`, `complete` and `groups`. Each group contains its zero-based `group`, `ports`, `owners` and `quota_headroom` in the committed placement order. Each owner reports `port`, `status` and `capacity`. An `ok` capacity contains the three quotas, logical byte charges, `segment_writable` and optional per-path measurements. Quantities use exact decimal strings. Unknown measurements are `null`. An owner that times out, refuses the probe, lacks the RPC or supplies invalid evidence has `capacity: null`. The command prints any partial report and exits nonzero if any owner failed. An invalid configuration or unavailable placement lock fails before the report.

`quota_headroom` is the minimum of each remaining quota across the three owners. It is `null` if an owner failed the probe or any sample reports a write fence, even when the other owners have spare quota. Each owner samples independently. Per-path filesystem readings can refer to the same pool, and logical headroom cannot predict free disk space or guarantee admission of a future write. The generation identifies the observed manifest, which can differ from the running router after a manual restore.

For [large clusters](LARGE_CLUSTER.md#inspect-large-cas-metadata), use the
authority dashboard with `FORGE_LARGE_INVENTORY=1` on all three members per
group. The dashboard binds capacity probes to the large profile. The CLI
requires a standard placement.

## Inventory pin lifetime

One pageable revision can be pinned per owner. Its fixed 30-second deadline starts when the owner begins opening the revision. Continue with the returned single-use cursor before the deadline. A fresh inventory snapshot replaces the previous pin. Completing the final page releases it. An expired, replaced, already used, or pre-restart cursor returns HTTP 410 when processed. A fresh request opens the current revision after restart.

An idle timer drops a parked snapshot at its deadline without waiting for another inventory request. A single page slot covers queued and running inventory work even if its HTTP connection closes. On HTTP 503, retry after a short delay. A page may hold the revision while a synchronous index operation finishes. A page that finishes after its deadline drops the snapshot and returns HTTP 410 to a still-connected caller. Capacity polling may briefly read index metadata independently. Each owner enforces these limits locally, so simultaneous diagnostic sessions on several owners can pin pages on several volumes.

The `forge_cache_inventory_idle_pins` gauge in `/metrics` reports zero or one parked snapshot. A running page holds its own revision until it finishes. Metric polling observes the parked slot without consuming the cursor or driving cleanup. Dropping a revision allows redb to reuse its pages. The apparent length and allocated blocks of the index can remain at the earlier high-water mark.

## Verification

Run from the repository root on Linux with the locked dependencies cached.

    cargo test --offline --locked --manifest-path native/service/Cargo.toml --lib store::inventory::tests
    cargo test --offline --locked --manifest-path native/service/Cargo.toml --test owner_capacity capacity_ -- --test-threads=1 --show-output
    cargo build --offline --locked --manifest-path native/service/Cargo.toml --bin=forge-service --example forge-verify
    native/service/target/debug/examples/forge-verify native-inventory-pins native/service/target/debug/forge-service

The Rust fixture counts range construction for empty and populated stores. The wire fixture checks that capacity polls follow writes while an open inventory cursor retains its earlier summary. The fixtures also compare fixed-size data against the logical charges and independently check file lengths, per-file and combined allocations, and Linux available space. A synthetic segment tail exercises sparse allocation. Replacing either pathname on a newly created store verifies that physical counters continue to describe the opened files. A byte-identical index copy also goes through reopen and record verification. These are single-owner checks at small scale. Physical occupancy under sustained churn and behavior at real volume exhaustion still need measurement.

The Rust pin fixture rewrites a fixed-size action 24 times before expiry and 24 times after expiry, around the real 30-second deadline. It checks the original continuation under churn, waits for the idle pin gauge to clear without sending further inventory requests, and then demands HTTP 410. It reconciles redb file allocation with filesystem block counts on both sides of expiry and verifies surviving bytes, the final action and empty cursor state after reopening. Run `cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service inventory::tests` for the idle timer, deadline, replacement and page-slot unit checks. The store tests also verify that dropping a partially read snapshot releases the redb read guard.

On Linux ARM64 with tmpfs the previous Node pin fixture observed release after 30.06 seconds without another inventory request. The stale cursor returned HTTP 410. Index allocation grew from 753,664 bytes initially to 4,739,072 bytes after reopen. Releasing a revision allows reuse and does not guarantee that allocated space returns to the filesystem.
