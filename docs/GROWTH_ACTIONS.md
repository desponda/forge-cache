# Stopped growth with shared action dependencies

`growth-actions-v1` compares the cost of offline `grow` when actions repeatedly refer to the same moved objects and when each action has distinct moved dependencies. The two cases use the same source CAS corpus, one initial triple, an incoming triple of weight one, and the same action key count, dependency-reference count and encoded action byte count. The shared case uses two common digests. The disjoint case gives each action its own pair. Each action has distinct encoded metadata in both cases.

The fixture creates private stopped stores and invokes the real `grow` command. It uses synthetic ports in the membership record and opens no listeners. The independent fixture model fully sorts the 65,536 placement ranks for a one-to-two equal-weight append. It generates exactly the required moved objects and eight retained controls, mirrors all source bytes to the original triple, and supplies fresh directories for the new triple. Both cases copy identical logical payloads. Trial output includes the corpus SHA-256 so comparisons can confirm inputs match.

## Run on Linux

Use a binary that supports the fixture's Store layout, membership receipt, and `grow` report. Keep both binaries on compatible revisions when testing a change. Record the source revisions, dirty state, build flags, Rust version, CPU, RAM and trial filesystem with the JSONL report. Use `TMPDIR` to select that filesystem.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example growth-actions
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --bin forge-service --example growth-actions
bench=native/service/target/release/examples/growth-actions
service=native/service/target/release/forge-service
"$bench" "$service" > /tmp/growth-actions-small.jsonl
"$bench" "$service" --full > /tmp/growth-actions-full.jsonl
```

To compare two compatible executables with the same fixture, pass `--compare PATH_TO_SECOND_BINARY` to either profile. The report fingerprints both binaries. For each case both executables run in adjacent trials, and their order alternates across pairs. The shared and disjoint order also alternates. Keep all pairs and report the median and range for each case and executable.

| Profile | Actions per trial | Moved objects | Moved bytes per new owner | Pairs |
| --- | ---: | ---: | ---: | ---: |
| Small | 32 | 64 | 4 MiB | 1 |
| Full | 512 | 1,024 | 64 MiB | 5 |

Each trial also has eight retained 64 KiB blobs. The full trial needs about 386 MiB of segment payload across six replicas, plus indexes and filesystem overhead. The cutover child has a 30-second deadline and bounded diagnostic capture. Seeding, fixture generation, post-grow verification and cleanup fall outside the elapsed cutover interval. Run the small profile before treating a full run as performance evidence.

## Evidence and limits

The benchmark checks committed generation, scanned row count, moved object count, logical bytes and three copies in the CLI report. It reopens all six stores and compares every expected payload byte, including historical source copies and retained keys absent from the new group. It checks the expanded membership order and placement receipt, exact action count and total encoded bytes, and every stored action result against the fixture. Any mismatch fails the trial.

Elapsed time spans process launch to first observation of exit. The driver reads `/proc/<pid>/io` while the exited child is still waitable, before reaping it. `rchar` and `wchar` count bytes returned by read-like and write-like calls, including page-cache hits, metadata and the report itself. `syscr` and `syscw` count calls. `read_bytes`, `write_bytes` and `cancelled_write_bytes` are kernel task I/O accounting. These values are separate from device counters or segment lengths. In particular, a warm cache or tmpfs can make storage-byte counters small while logical I/O remains substantial.

RSS and kernel lifetime high-water RSS are sampled from `/proc/<pid>/status` every two milliseconds while the process is live. Both can miss an unsampled final peak. Very short trials may have no RSS observation, reported as `null` with the sample count. Because the fixture starts stopped stores and uses direct verification, it measures the offline command and leaves service shutdown, traffic interruption, and restart time outside the sample. It does not establish live growth or device-level write amplification.

## Local baseline

Release binaries built from service revision `83382b8c5916d4d32ceb31d59009c156d2d90e36` with Rust 1.101.0 ran on a network-disabled ARM64 Linux 7.3.9 VM using tmpfs. The small run passed the same binary in both slots to exercise the comparison path. The full run used one binary for five pairs. Every trial verified every action and expected copy.

| Profile | References | Cutover trials (ms) | Peak sampled RSS range (KiB) |
| --- | --- | --- | --- |
| Small | Shared | 129.595, 129.133 | 13,764–13,764 |
| Small | Disjoint | 128.925, 128.415 | 13,760–13,760 |
| Full | Shared | 1,708.802, 1,669.473, 1,653.242, 1,707.687, 1,727.858 | 15,520–15,544 |
| Full | Disjoint | 1,709.480, 1,674.130, 1,672.913, 1,664.215, 1,752.940 | 15,524–15,532 |

Within each profile the process I/O counters matched across every trial. Small recorded 39,705,913 `rchar`, 22,496,424 `wchar`, 550 read calls and 439 write calls. Full recorded 480,763,193 `rchar`, 216,555,438 `wchar`, 7,430 read calls and 6,394 write calls. `read_bytes`, `write_bytes` and `cancelled_write_bytes` were all zero on the memory-backed filesystem. The I/O baseline establishes the cost of the current repeated verification workload and makes no speedup claim.
