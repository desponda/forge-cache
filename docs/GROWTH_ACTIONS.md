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

The measurement requires permission to read a direct child's final
`/proc/<pid>/io` after exit and before `wait`. Some Linux environments
allow live counters but deny this final read. In that case the benchmark
fails without a trial record for that cutover. Discard incomplete pairs.
Do not substitute live samples or change the runner's privileges.

The Linux test checks this permission independently with a second
waitable child. It requires either the reported output and final write
counters or, only when the probe also gets `EACCES`, that exact error
at the final counter read. The tests also exercise live write accounting
and validate all seven counter fields on every Linux run. A passing test
on a restricted runner does not qualify it for this benchmark.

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

## Single-scan comparison

In the original single-scan implementation, growth scanned the action index once after the destination inventory checks. It reread all three copies of each newly encountered dependency. A memo held up to 4,096 successful digest and size pairs for that scan. Additional distinct dependencies and uncached repeats required all three payload reads. The later destination reuse experiment below supersedes this behavior.

The full paired run compared release revisions `b1c515d` and `d9f50d6` with Rust 1.101.0 on Linux ARM64 7.3.9, four virtual CPUs and tmpfs. All 20 trials verified 512 actions, 3,096 source copies and 3,072 destination copies apiece. Values appear in pair order within each row.

| Dependencies | Build | Cutover trials (ms) | Median (ms) | Median rchar | Highest observed VmHWM (KiB) |
| --- | --- | --- | ---: | ---: | ---: |
| Shared | Prior | 1913.2, 1753.1, 3839.9, 1672.1, 1817.5 | 1817.5 | 480763193 | 15796 |
| Shared | Single scan | 1345.0, 1303.8, 1633.4, 1335.5, 1310.3 | 1335.5 | 279829817 | 15648 |
| Disjoint | Prior | 1692.2, 1689.5, 1697.3, 1695.5, 1720.4 | 1695.5 | 480763193 | 17828 |
| Disjoint | Single scan | 1701.7, 1720.8, 1697.0, 1694.1, 1687.8 | 1697.0 | 480763193 | 15664 |

Shared dependencies reduced median process reads by 41.8% and median cutover by 26.5%. The slowest prior trial remains unexplained. The disjoint control showed no read reduction and a 1.5 ms increase in median time. Median wchar stayed at 216,555,438 bytes throughout. This measures the stopped command on memory-backed storage. Client drain, process restarts and device traffic remain outside the timing.

## Wide dependency profile

`--wide` runs two pairs with 2,304 actions and 4,608 moved 8 KiB objects. The disjoint case checks all 4,608 distinct dependencies, exceeding the 4,096-entry verification cache. The shared control checks the same two dependencies across all actions. Both cases move 36 MiB per target under a 64 MiB per-store payload quota and verify all three moved copies, the old copies and every saved action. Each trial retains the existing 30-second cutover deadline.

```sh
"$bench" "$baseline" --compare "$candidate" --wide > /tmp/growth-actions-wide.jsonl
```

This runs eight private stopped trials and alternates binary and case order. `--wide` also accepts one binary. `--full` and `--wide` select separate profiles, while the default and full corpus fingerprints retain their existing values. Record the two binary hashes, corpus fingerprint and all trial records with the comparison.

## Destination scan reuse

The final scan already reads and verifies every payload on every destination. It checks source membership, placement, counts and logical bytes. Keep immutable references to the three stores for the subsequent action pass. A moved dependency requires exact digest and length membership on each destination. Earlier success can serve a repeated reference within the same action scan, up to 4,096 cached pairs. Later misses repeat three metadata lookups. No result crosses an invocation or applies to live traffic. A single-owner rebuild continues to read its replacement payloads independently.

This relies on exclusive ownership throughout stopped growth. A missing target, scan failure or invalid dependency aborts before publishing membership. New media damage after verification is outside the scan guarantee. Do not extend this approach to a concurrent writer or a retained result after restart.

Paired ARM64 Linux 7.3.9 trials used four virtual CPUs, tmpfs and Rust 1.101.0. The release baseline at `30c39db` used SHA-256 prefix `863c675107a7`. The candidate with the destination scan change used `dc7a3054722b`. Corpus fingerprints start with `94b134e3301c` for full and `4f0d810f3451` for wide. Run the comparison commands above for each profile. All 28 trials passed action, source and destination checks. Times are rounded to milliseconds in pair order.

| Profile | Dependencies | Baseline ms | Reuse ms | Baseline rchar | Reuse rchar |
| --- | --- | --- | --- | ---: | ---: |
| Full | Shared | 1593, 1351, 1308, 1314, 1315 | 1490, 1391, 1459, 1439, 1311 | 279829817 | 279436601 |
| Full | Disjoint | 2049, 2037, 1891, 2173, 1829 | 1312, 1303, 1422, 2876, 1359 | 480763193 | 279436601 |
| Wide | Shared | 603, 586 | 588, 589 | 166767929 | 166718777 |
| Wide | Disjoint | 826, 822 | 595, 600 | 279964985 | 166718777 |

Full disjoint median process reads fell 41.9% and median time fell from 2037 to 1359 ms. Full shared median time increased from 1315 to 1439 ms with almost unchanged read traffic. The 2876 ms candidate trial was slower than every baseline disjoint trial. This host also ran other local work during the full profile. Rerun on isolated persistent storage before drawing latency conclusions. Wide disjoint median time fell from 824 to 598 ms, with median high water increasing from 19272 to 20286 KiB. Median `wchar` stayed at 216555438 bytes for full and 129791023 for wide.
