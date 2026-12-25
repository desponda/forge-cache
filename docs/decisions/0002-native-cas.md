# 2. Publish verified segments through a SQLite manifest

This decision covers the `forge-cas` HTTP experiment. The [Rust gRPC service](0004-rust-reapi.md) uses a separate redb index.

**Experimental choice.** Keep the Node implementation as an independent reference. Store Rust CDC v1 payloads in one append-only file and ordered references in bundled SQLite via rusqlite. This separates immutable payload I/O from manifest updates without introducing a new transaction manager. The alternatives are inline SQLite blobs, which also pass through the WAL, and a custom index with its own recovery protocol. Compare equivalent durability, cleaning costs and host writes before choosing a production layout.

## Write contract

One process owns the directory. Admission checks SHA-256, logical size, manifest counts, deduplication and remaining segment capacity. Each group of missing chunks syncs before the manifest transaction commits with SQLite WAL and synchronous FULL. A successful PUT follows commit. Duplicate PUTs verify the existing content. Failed writes can leave unreferenced bytes that consume capacity. A failed segment write requires reopening. SQLite and the filesystem must honor their sync contracts.

GET checks part order, offsets, lengths, chunk digests and the final object digest. Hits never refresh payload. Startup checks foreign keys and the highest referenced end. A process-exit test and injected transaction failures exercise this contract. Power loss and failed device flushes still require separate qualification.

## Run the local fixture

Use Linux, Rust 1.89+ and `cc` on PATH. From the repository root run the reference crate tests and build the manual fixture:

    cargo test --locked --manifest-path native/Cargo.toml
    cargo build --locked --manifest-path native/Cargo.toml --bin forge-cas

For just the process-level replay, run:

    cargo test --locked --manifest-path native/Cargo.toml --features reference --test native_replay

The Rust replay uses Cargo’s test-built `forge-cas`. It compiles a C object, checks duplicate and invalid PUTs, restarts the server, verifies the retrieved bytes, then links and runs a program. Results appear as Cargo test output. For manual checks run `native/target/debug/forge-cas DIR 0` with an existing empty private directory. Use the printed loopback address for GET or PUT at `/cas/<lowercase SHA-256>`. PUT requires Content-Length. httparse handles bounded header parsing. Two workers each accept a single connection at a time. Each has a read-only SQLite connection and shares the segment. PUTs serialize only after receiving the body. Two slow clients can occupy all workers until timeout. Keep the endpoint on a trusted machine.

The fixture caps a logical object at 16 MiB, segment length at 64 MiB, objects at 65,536 and references at 262,144. At capacity it returns 507. Database, WAL and temporary files require additional space. This format is independent of the Node database. This fixture has no automatic eviction, interior compaction, action cache, REAPI listener or authentication. If first initialization stops between file creation and schema commit, preserve both files for diagnosis and use a new empty directory. Never delete an existing index to bypass an open error.

## Offline removal and recovery

Stop the service and use the current authoritative index. Run `native/target/debug/forge-cas DIR evict SHA256` with one lowercase digest. This removes the key from the cache. The command returns evicted=false on a miss. With a live reader the library refuses maintenance. With a damaged victim, verification fails before deletion.

An immediate transaction verifies the victim, removes its ordered references, drops only chunks with no remaining owners and removes its object row. The first actual eviction builds a persistent index on parts(chunk) for owner and foreign key checks. Reserve space for the build, WAL and additional index entries on subsequent writes. A failed command may have committed. Reopen and check the key before retrying.

Eviction releases metadata slots. It leaves segment bytes untouched. This ordering keeps the old payload intact if the transaction rolls back or the process exits before commit. After commit, a separate reclaim-tail pass can release an unused suffix. A gap before a live extent stays charged. There is no secure erase, interior reuse or background cleaning.

### Reclaiming the tail

After an interrupted write, stop the service and retain the original index, WAL and segment together. Only use this operation with the authoritative index. An older, internally consistent backup can omit acknowledged objects. If the index is stale or its history is uncertain, preserve the directory and start a fresh cache instead.

Run `native/target/debug/forge-cas DIR reclaim-tail` to check SQLite integrity, references, extent overlap and every object's contents under exclusive ownership. The command shortens and syncs the file only after checking the entire committed view. It prints the reduction in file length. This is not a device space measurement. Repeating it after success should return zero. If interrupted or a sync fails, reopen and verify again. This maintenance pass may scan substantially more logical bytes than the physical segment size. It never runs on a read and cannot recover gaps before the last live chunk.

## Bound the cost of admission accounting

The sole writer caches committed object and part counts in memory. Under BEGIN IMMEDIATE, check [data_version](https://sqlite.org/pragma.html#pragma_data_version) on the same connection. Recount on first use, after an external commit or after a failed commit. Install the exact increment only after successful publication. A duplicate increments neither count. A failed PUT still charges any appended bytes.

Only the shipped schema is supported. SQLite does not change this version for writes on the same connection. Custom triggers that mutate manifests would invalidate accounting. Offline eviction invalidates the totals before commit. Any future repair on this connection must also maintain or invalidate them. Persistent counters would add another metadata mutation and require a migration.

### Admission v1

From native/ run `cargo build --release --locked --example admission`, then `taskset -c 3 target/release/examples/admission`. For the baseline copy the example alone into 5aafcb2. Run baseline, candidate, candidate, baseline. Each invocation rotates three starting populations across three rounds. The shared host ran Debian 13, Linux 6.18.64, Rust 1.100.1, Xeon Platinum 8573C, 18,440,076 KiB visible RAM and overlayfs.

Each fresh 128 MiB segment allows 131,072 objects and parts each. Seed distinct 1 KiB objects directly in one transaction outside timing. Seed 42 with a unique little-endian prefix. Warm with a GET miss for each timed key. Then run 256 serial new PUTs with WAL/FULL, including the first recount. After reopening, check every new object and sample existing data. Thread CPU comes from Linux schedstat. Device writes are unknown.

Median across six trials in microseconds, with ranges for p50. Tail estimates use only 256 samples per trial. Full trial summaries accompany the PR.

| Seeded | Counts | p50 (range) | p95 | p99 | Mean CPU per PUT |
| ---: | --- | ---: | ---: | ---: | ---: |
| 0 | Scan | 813 (759–1624) | 1677 | 3267 | 244 |
| 0 | Cached | 784 (719–797) | 1622 | 2593 | 223 |
| 4096 | Scan | 866 (785–990) | 2371 | 5058 | 329 |
| 4096 | Cached | 761 (730–773) | 1400 | 2829 | 235 |
| 65536 | Scan | 3579 (3345–5417) | 6777 | 16316 | 3102 |
| 65536 | Cached | 808 (804–861) | 2062 | 4884 | 299 |

The largest case shows a clear reduction in CPU and latency here. Small-store ranges overlap. This workload omits eviction, multiple writers, HTTP and physical NVMe measurements.
