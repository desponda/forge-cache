# Native owner restart cost

From the repository root on Linux, build the release owner and the Rust replay driver. Set `TMPDIR` to a private directory on the filesystem under test. The default matrix uses 16 fresh stores and seeds 34 MiB in total.

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml --bin forge-service --example restart-replay
native/service/target/release/examples/restart-replay native/service/target/release/forge-service > restart.jsonl
```

The default cells cross 64 and 1,024 objects, four owner profiles, and two shutdown paths. The driver emits one JSON line per completed cell. Use `--objects 64,1024,4096`, `--object-bytes 16384`, and `--trials 3` to vary occupancy, payload size, and repetitions. The maximum is four distinct counts, five trials, 64 MiB seeded per cell, and 4 GiB across the matrix. The runner has a four-minute budget and deletes each disposable store after its cell. It reverses both the count and treatment order on even trials. Record the tested revision, driver revision, compiler, filesystem, and volume configuration alongside the JSONL. Use the same release replay driver for both owner revisions in a timing comparison.

| Profile | Settings |
| --- | --- |
| `default` | Standard owner with inventory disabled |
| `inventory` | `FORGE_INVENTORY_PORT=0` |
| `inventory-tracked` | Inventory and `FORGE_TRACK_OWNERS=1` |
| `fifo` | `FORGE_RETENTION=fifo` with inventory enabled |

All profiles use the same quotas and seed data at a given object count and size. Each immutable object is exactly 4 or 16 KiB, includes its ordinal, and has a distinct digest. The runner waits for every seed acknowledgement, closes the client, then sends SIGTERM and requires exit status zero or sends SIGKILL and verifies the terminating signal. SIGKILL interrupts normal process shutdown with all seed RPCs already acknowledged. The fixture starts a new owner on the original gRPC port. Neither arm clears the filesystem cache. This is a warm-host, process-level restart measurement. Use the [write interruption fixture](VERIFICATION.md#native-process-loss) for interrupted publication.

## Reading the measurements

Times use the client's monotonic clock and are emitted in nanoseconds.

| Field | Measured interval |
| --- | --- |
| `shutdownNs` | Signal dispatch to the old process's exit event |
| `socketNs` | Restart spawn to the owner's stdout listener announcement, after the gRPC bind and any inventory bind |
| `readDispatchNs` | Restart spawn to the first gRPC read dispatch, including the optional procfs sample and client construction |
| `firstVerifiedNs` | Restart spawn to the first complete reply with the expected digest, size, status and bytes |
| `firstReadRpcNs` | Read dispatch to that verified reply, including channel readiness |
| `firstWaveVerifiedNs` | Restart spawn to completion of the first four concurrent verified reads |
| `sustainedVerifiedNs`, `sustainedWindowNs` | End of 16 waves of four verified reads, measured from restart and from the first verified reply respectively |
| `waveNs` | Individual four-read wave durations |
| `auditNs` | The subsequent complete byte-for-byte audit of every seeded object, excluded from the startup and sustained windows |

Divide 64 by `sustainedWindowNs / 1e9` for verified reads per second in the fixed wave sequence. Keep raw trial values. The measured waves are too few for a tail-latency claim. A startup snapshot of `/proc/PID/io` reports `rchar`, `syscr`, and `read_bytes` when available. These are cumulative process counters, including work outside the segment. Warm cache hits can consume logical read bytes without increasing `read_bytes`. The file samples report apparent lengths and allocated blocks before restart and after the full read audit. They do not measure device writes. [Filesystem observations](CAPACITY.md)

## Owner phase measurements

Set `FORGE_OWNER_STARTUP_PHASES=1` on a direct owner to emit one JSON line on standard error. Unset or `0` disables it. The line is at most 512 bytes and contains the fixed event `forge_owner_startup`, schema `version` 1, elapsed nanoseconds, and `null` for phases that did not run. It contains no directory, endpoint, digest, or tenant data. The owner writes the record after the configured sockets bind, before the inventory or gRPC servers start and before the existing stdout listener line. If startup fails or exits before reaching that point, no timing record is emitted. Keep the log sink drained during the measurement.

| Field | Owner-side interval |
| --- | --- |
| `total_ns` | Direct-owner configuration entry to the point immediately before emitting the record |
| `volume_open_ns` | Opening or creating the store, including segment and directory sync, redb open or recovery, and store metadata checks |
| `identity_ns` | The standard owner's member identity lookup or first assignment |
| `ownership_audit_ns` | Full ownership audit for tracked inventory or retention, including action dependency reconstruction |
| `inventory_scan_ns` | Chunk metadata occupancy pass for inventory without ownership tracking |
| `retention_prepare_ns` | Retention queue allocation and reconstruction after the audit, including the FIFO and second-chance policies |
| `grpc_bind_ns`, `inventory_bind_ns` | The individual binds for the gRPC socket and optional inventory socket |

The benchmark enables this flag on restarts and includes the validated record as `ownerStartupPhases`. It also checks that seeding emits no record. Use `--no-owner-phases` for the same driver against an earlier binary or to measure the flag's overhead. The external `socketNs` still includes process spawn, scheduling, the diagnostic write when enabled, and stdout observation. Profile phases are disjoint; the difference between `total_ns` and their sum includes uninstrumented setup. Run `cargo test --locked --manifest-path native/service/Cargo.toml startup` for the timing schema and audit-boundary regressions.

## Synchronous startup work

These counts follow the source path for this fixture. Each object fits within the CDC minimum chunk size, so $N$ objects of size $S$ create $N$ unique chunk rows and $N$ manifest references. The fixture seeds no actions or repair obligations. Run the deterministic model without building or launching an owner.

```sh
cargo run --locked --release --manifest-path native/service/Cargo.toml --example restart-replay -- --model-only
```

| Path | Modeled startup work above the common reopen |
| --- | --- |
| Default | Existing member identity lookup. The store reads metadata and validates the empty repair queue. It does not walk the CAS payloads. |
| Inventory | Default owner work plus one pass over $N$ chunk metadata rows to calculate occupancy. |
| Inventory tracked | One full ownership audit. It visits $N$ manifests and $N$ chunk rows, builds and sorts extent metadata, reads $N \times S$ payload bytes, and hashes those bytes once as chunks and again as whole objects. |
| FIFO | The same ownership audit plus a second walk over $N$ object rows to rebuild the cold queue and membership map. |

The common reopen locks and syncs the segment and its directory, opens redb, and checks usage and table counts before the role-specific work. A killed process can cause redb to load allocator state or recover the index before any Forge audit. The model excludes redb page visits, filesystem cache effects and synchronization time. At 1,024 objects of 4 KiB, the tracked profiles model 4 MiB of segment reads and 8 MiB of SHA-256 input per startup. At 16 KiB the same row counts model 16 MiB and 32 MiB respectively. [Owner startup](../native/service/src/main.rs) · [Store reopen](../native/service/src/store.rs) · [Occupancy pass](../native/service/src/store/inventory.rs) · [Ownership audit](../native/service/src/store/audit.rs) · [Retention queue rebuild](../native/service/src/store/retention.rs)

Compare owner phase times within each trial and shutdown mode. Use `volume_open_ns` in the default profile to measure added reopen work after SIGKILL. Compare `inventory_scan_ns`, `ownership_audit_ns`, and `retention_prepare_ns` to see where each option spends its startup time. Then vary $S$ at fixed $N$ to test audit byte costs, and vary $N$ at fixed $S$ to test row scaling. When using an earlier binary without phase timings, compare `socketNs` across matching cells. Function-level CPU or syscall profiling on a separate run can resolve overlapping file, hashing, and allocator work within a phase.

The model and fixture checks establish expected work and recovery assertions. Persistent storage, cold page caches, action dependencies, heavily shared chunks and power-loss recovery remain separate measurements. [Production recovery gates](PRODUCTION.md#evidence-required-before-release)

## Linux verification

The historical Node driver used Linux ARM64 7.3.9, four virtual CPUs, 4 GB RAM, tmpfs and Node 24.24.0. At 1,024 objects of 4 KiB the default profile took 3.8 ms from spawn to the first verified read after SIGTERM and 4.7 ms after SIGKILL. Inventory took 4.4 and 8.0 ms, tracked inventory 20.3 and 21.0 ms, and FIFO 21.2 and 23.9 ms respectively. Every cell verified the full corpus. The one-trial timings include scheduling and process startup and cannot establish a recovery deadline.

A separate instrumented run with the Node driver on the same VM measured 1,024-object SIGKILL recovery. The ownership audit took 16.67 ms of 18.30 ms measured inside tracked inventory startup and 16.40 ms of 18.27 ms inside FIFO startup. All 16 cells passed phase coverage and full byte verification. These internal totals exclude process launch and client work.
