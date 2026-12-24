# Native owner restart cost

Run the benchmark against a Linux release build with Node 24. Set `TMPDIR` to a private directory on the filesystem under test. The default matrix uses 16 fresh stores and seeds 34 MiB in total.

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml
npm ci --ignore-scripts
node scripts/native-restart-load.mjs native/service/target/release/forge-service > restart.jsonl
```

The default cells cross 64 and 1,024 objects, four owner profiles, and two shutdown paths. The script emits one JSON line per completed cell. Use `--objects 64,1024,4096`, `--object-bytes 16384`, and `--trials 3` to vary occupancy, payload size, and repetitions. The maximum is four distinct counts, five trials, 64 MiB seeded per cell, and 4 GiB across the matrix. The runner has a four-minute budget and deletes each disposable store after its cell. It reverses both the count and treatment order on even trials. Record the tested revision, compiler, filesystem, and volume configuration alongside the JSONL.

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

## Synchronous startup work

These counts follow the source path for this fixture. Each object fits within the CDC minimum chunk size, so $N$ objects of size $S$ create $N$ unique chunk rows and $N$ manifest references. The fixture seeds no actions or repair obligations. Run the deterministic model without a service binary or Node dependencies.

```sh
node scripts/native-restart-load.mjs --model-only
```

| Path | Modeled startup work above the common reopen |
| --- | --- |
| Default | Existing member identity lookup. The store reads metadata and validates the empty repair queue. It does not walk the CAS payloads. |
| Inventory | Default owner work plus one pass over $N$ chunk metadata rows to calculate occupancy. |
| Inventory tracked | One full ownership audit. It visits $N$ manifests and $N$ chunk rows, builds and sorts extent metadata, reads $N \times S$ payload bytes, and hashes those bytes once as chunks and again as whole objects. |
| FIFO | The same ownership audit plus a second walk over $N$ object rows to rebuild the cold queue and membership map. |

The common reopen locks and syncs the segment and its directory, opens redb, and checks usage and table counts before the role-specific work. A killed process can cause redb to load allocator state or recover the index before any Forge audit. The model excludes redb page visits, filesystem cache effects and synchronization time. At 1,024 objects of 4 KiB, the tracked profiles model 4 MiB of segment reads and 8 MiB of SHA-256 input per startup. At 16 KiB the same row counts model 16 MiB and 32 MiB respectively. [Owner startup](../native/service/src/main.rs) · [Store reopen](../native/service/src/store.rs) · [Occupancy pass](../native/service/src/store/inventory.rs) · [Ownership audit](../native/service/src/store/audit.rs) · [Retention queue rebuild](../native/service/src/store/retention.rs)

Compare `socketNs` within each trial and shutdown mode. Inventory minus default includes the occupancy walk and dashboard startup. Tracked inventory minus inventory replaces the occupancy walk with the full audit while keeping the dashboard enabled. FIFO minus tracked inventory adds the queue rebuild and switches the owner role, which also omits the extra standard-owner identity lookup. Compare SIGKILL and SIGTERM first in the default profile to estimate the added reopen cost before the extra scans. Then compare sizes at fixed $N$ and counts at fixed $S$. Growth in startup logical reads with $S$ should appear in the audited profiles. Growth with $N$ alone can also come from redb or queue metadata. These comparisons identify candidate dominant stages. Function-level CPU or syscall profiling on a separate run can resolve overlapping file, hashing, and allocator work.

The model and fixture checks establish expected work and recovery assertions. Live timings for the exact revision still need the Linux run. Persistent storage, cold page caches, action dependencies, heavily shared chunks and power-loss recovery remain separate measurements. [Production recovery gates](PRODUCTION.md#evidence-required-before-release)

## Linux verification

One run used Linux ARM64 7.3.9, four virtual CPUs, 4 GB RAM, tmpfs and Node 24.24.0. At 1,024 objects of 4 KiB the default profile took 3.8 ms from spawn to the first verified read after SIGTERM and 4.7 ms after SIGKILL. Inventory took 4.4 and 8.0 ms, tracked inventory 20.3 and 21.0 ms, and FIFO 21.2 and 23.9 ms respectively. Every cell verified the full corpus. The one-trial timings include scheduling and process startup and cannot establish a recovery deadline.
