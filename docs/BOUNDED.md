# Bounded storage in the Node reference

Historical. These commands and storage guarantees describe the retired SQLite server. Use a separate checkout at `eac9d4df1af8419bfb9e1665631ddf665a0f9c28` to reproduce them. Use Linux, Node.js 24.22.3 or newer in the 24.x line and Bazel 7.6.1 on PATH. Run from a clean checkout. For the Rust service, see [its separate storage contract](decisions/0004-rust-reapi.md#storage).

    npm ci --ignore-scripts
    node --test
    npm run demo
    npm run replay
    npm run smoke:linux
    npm run --silent benchmark > ../forge-results.json

Use npm run benchmark -- --ci for a single pair. The full command alternates order across five pairs and prints versioned JSON. Keep the output outside the checkout so Git status describes the measured code. No network is required for the benchmark. When cc is present it compiles a tiny C object. The Linux smoke script uses fresh output bases and requires local execution, a remote hit, then local execution with an edited input for each transport. It compares all six outputs byte for byte.

## Admission and recovery

    FORGE_MAX_BYTES=67108864 npm start -- forge.db 9091 9092

The default is 1 GiB of unique live payload across CAS and AC. Zero permits only empty objects. A lower startup budget than existing live bytes fails without discarding entries. Reopen with a sufficient limit. A single object must fit by logical length even if it deduplicates. HTTP returns 507 and gRPC returns RESOURCE_EXHAUSTED for quota refusal. Transport size limits also apply.

The reference also limits live objects (FORGE_MAX_OBJECTS, default 65,536) and ordered chunk references (FORGE_MAX_PARTS, default 262,144). Every empty object occupies one object slot. Repeated and shared chunks consume one part slot per reference. These configurable defaults limit the size of full inventory and eviction scans. They are provisional for local use. All three budgets accept nonnegative safe integers. Startup refuses a database above any limit without evicting it. Raise the affected limit to reopen older databases.

Admission must satisfy all three limits in the same transaction. An object that cannot fit by itself or an action that would require evicting CAS fails with the usual quota error. The inventory exposes maxObjects, maxParts and partCount alongside the object list.

One service owns the database. BEGIN IMMEDIATE serializes admission. Replacement, orphan collection, eviction, counters and revision commit together. Failure rolls back tentative deletes. New and duplicate puts and verified reads move an ID to the newest position in a volatile 4,096-entry map. Untracked IDs go first in insertion ID order, including after restart. Victims lose their manifest before the last owner check. Repeated and shared parts can require multiple victims. Empty objects consume metadata and can be evicted without freeing payload.

An AC admission may displace other actions only. Evicting any CAS entry purges remaining AC entries in the same transaction. Inventory evictions includes those purges and invalidations counts the purge subset. Delayed uploads are possible. Both adapters decode the action and verify every distinct direct file and stdout/stderr digest on lookup. Empty CAS is implicit. Missing outputs, undecodable actions and output directories miss. Corrupt bytes cause an error. The storage layer still accepts opaque values. Clients must tolerate misses between requests because a hit does not pin subsequent downloads.

## Measurement boundaries

The dashboard and /api/inventory show a committed revision. Shared bytes equal logical minus unique payload. Provenance is unknown because a digest alone carries no repository or path. Metadata is SQLite dbstat record payload across tables and indexes minus live chunk bytes, excluding sqlite_schema. DB, WAL and shared memory lengths in benchmark results are separate footprint observations. They overlap other measurements and do not measure device writes. audit.mjs reconstructs ordered manifests and verifies every digest and owner from an independent read-only connection at the reported revision.

Connection-local triggers count payload insert and update bytes, including attempts rolled back. Writes outside admission count as refresh bytes. The benchmark reports the payload-only ratio against newly admitted encoded bytes. Committed inserted bytes exclude attempts that rolled back. Independent data_version, DB and WAL checks supplement instrumentation. Checksums cannot detect identical rewrites. Metadata, journal, maintenance and host write traffic are unavailable on this shared runner. No SSD endurance conclusion follows.

The known trace includes a prefix edit, an identical retry and repeated content. The unrelated trace includes tiny objects. Pressure starts above 90% of 1 MiB and adds 96 cold objects of 60 KiB. Each step probes an action and two hot objects. A missing hot output requires replaying its bytes. A missing action with retained bytes requires only metadata repair. These are simulated rebuilds, separate from Bazel execution. Timings include synchronous verification. Per-operation samples exclude fixture creation and phase audits. Treat fewer than 100 samples as insufficient for tail comparisons.

## Limits

The quota does not bound the WAL, disk allocation, transient admission space, metadata bytes or process memory. Admission stages count changes in memory and publishes them after commit. Startup, the first mutation, a changed SQLite data_version and eviction trigger reconciliation scans. Pressure sorts all candidate manifests. Inventory and audits scan the full database. SQLite blocks the event loop. Output verification can reconstruct many large files, and concurrent buffered requests and slow readers can exhaust memory. Multiple service owners with different quotas are unsupported. Rollback and clean reopen checks do not establish power-loss safety. Before larger deployments, test process interruption and disk exhaustion, instrument isolated host writes and measure eviction scans at larger limits.
