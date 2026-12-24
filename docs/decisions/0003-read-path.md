# 3. Keep transactional metadata while testing concurrent reads

The native experiment uses SQLite for ordered manifests and publication. Payloads remain in segment files. Readers must verify every returned chunk and the complete object. A one-chunk object needs only one hash check when the manifest has exactly one entry, with the same length and digest as the request.

## Evidence and decision

Run `cargo run --release --locked --example index_compare` from native/ on Linux. Each output row gives object bytes, round, lookup path and mean nanoseconds per read. The original experiment used the GET path in `7716eaf`, Rust 1.100.1, Xeon Platinum 8573C, 18,882,637,824 bytes of visible RAM, single-threaded on CPU 2. Each case starts with a 16 MiB segment cap, SQLite WAL/FULL and one object. No device writes were measured.

A local sensitivity test compared the two cached SQL lookups against a preloaded one-entry digest map. Both paths read the same warm file, checked SHA-256 and compared the result with the original bytes. Seed 42, one pinned CPU, shared Linux overlayfs, five alternating trials per variant after warming for one sixteenth of each trial. Values below are mean microseconds per verified read for each trial.

| Size and reads per trial | Lookup | Trials | Median | Range |
| --- | --- | --- | ---: | --- |
| 4 KiB × 32,768 | SQL | 8.653, 8.155, 8.016, 7.903, 8.215 | 8.155 | 7.903–8.653 |
| 4 KiB × 32,768 | Preloaded | 4.096, 4.144, 3.988, 4.080, 5.514 | 4.096 | 3.988–5.514 |
| 60 KiB × 4,096 | SQL | 69.144, 60.278, 61.130, 64.243, 60.993 | 61.130 | 60.278–69.144 |
| 60 KiB × 4,096 | Preloaded | 59.479, 56.802, 56.761, 55.627, 56.276 | 56.761 | 55.627–59.479 |

This exploratory test omits misses, updates, recovery and network costs. A key and location alone occupied 80 bytes before hash table overhead. A full RAM index would grow with the corpus. Test a fixed-budget cache on realistic small-object traces before considering a second index. Require measured hit rate, invalidation correctness and restart costs.

For now retain a single writer and evaluate independent read connections. Bound workers and active buffers. Reads should overlap a writer waiting for sync without changing the publication boundary. Measure single-client cost as well as tail latency at saturation. Keep database, segment and transport timing separate.

## Worker count

Choose two workers for the loopback fixture. Each owns a query-only SQLite connection. They share a locked segment and serialize PUTs after reading the body. The two-query GET relies on immutable, append-only publication. Before adding eviction, bind size and parts to one snapshot and pin reachable extents through verification.

An exploratory test compared the serial server with two and four workers using vectored responses. It ran six rounds covering every ordering, with 32 warmups and 128 verified requests per cell, fresh TCP and one hot key per size. At eight clients the median 1 MiB GET rate was 387, 718 and 560 requests/s respectively on the shared runner. At one client the median 60 KiB rates were 2,760, 2,365 and 2,057. The smaller pool allowed progress during a stalled upload and had the better concurrent result here. Single-client throughput regressed. Test connection reuse and small-object scheduling before raising concurrency. These short trials do not establish production limits.
