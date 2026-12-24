# 2. Publish verified segments through a SQLite manifest

**Experimental choice.** Keep the Node implementation as an independent reference. Store Rust CDC v1 payloads in one append-only file and ordered references in bundled SQLite via rusqlite. This separates immutable payload I/O from manifest updates without introducing a new transaction manager. The alternatives are inline SQLite blobs, which also pass through the WAL, and a custom index with its own recovery protocol. Compare equivalent durability, cleaning costs and host writes before choosing a production layout.

## Write contract

One process owns the directory. Admission checks SHA-256, logical size, manifest counts, deduplication and remaining segment capacity. Each group of missing chunks syncs before the manifest transaction commits with SQLite WAL and synchronous FULL. A successful PUT follows commit. Duplicate PUTs verify the existing content. Failed writes can leave unreferenced bytes that consume capacity. A failed segment write requires reopening. SQLite and the filesystem must honor their sync contracts.

GET checks part order, offsets, lengths, chunk digests and the final object digest. Hits never refresh payload. Startup checks foreign keys and the highest referenced end. A process-exit test and injected transaction failures exercise this contract. Power loss and failed device flushes still require separate qualification.

## Run the local fixture

Use Linux, Rust 1.89+, a C compiler and Node 24. From the repository root run

    cargo test --locked --manifest-path native/Cargo.toml
    cargo build --locked --manifest-path native/Cargo.toml --bin forge-cas
    node scripts/native-replay.mjs native/target/debug/forge-cas

The replay compiles a C object, checks duplicate and invalid PUTs, restarts the server, verifies the retrieved bytes and links and runs a program. For manual checks run `native/target/debug/forge-cas DIR 0` with an existing empty private directory. Use the printed loopback address for GET or PUT at `/cas/<lowercase SHA-256>`. PUT requires Content-Length. httparse handles bounded header parsing. Two workers each accept a single connection at a time. Each has a read-only SQLite connection and shares the segment. PUTs serialize only after receiving the body. Two slow clients can occupy all workers until timeout. Keep the endpoint on a trusted machine.

The fixture caps a logical object at 16 MiB, segment length at 64 MiB, objects at 65,536 and references at 262,144. At capacity it returns 507. Database, WAL and temporary files require additional space. This format is independent of the Node database. There is no eviction, interior compaction, AC, native REAPI service or authentication yet. If first initialization stops between file creation and schema commit, preserve both files for diagnosis and use a new empty directory. Never delete an existing index to bypass an open error.

## Offline recovery of unpublished tails

After an interrupted write, stop the service and retain the original index, WAL and segment together. Only use this operation with the authoritative index. An older, internally consistent backup can omit acknowledged objects. If the index is stale or its history is uncertain, preserve the directory and start a fresh cache instead.

Run `native/target/debug/forge-cas DIR reclaim-tail` to check SQLite integrity, references, extent overlap and every object's contents under exclusive ownership. The command shortens and syncs the file only after checking the entire committed view. It prints the reduction in file length. This is not a device space measurement. Repeating it after success should return zero. If interrupted or a sync fails, reopen and verify again. This maintenance pass may scan substantially more logical bytes than the physical segment size. It never runs on a read and cannot recover gaps before the last live chunk.
