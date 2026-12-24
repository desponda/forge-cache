# Live scrub throughput and foreground reads

This fixture pairs a live [scrub](SCRUB.md) with a foreground-only control. It also exercises incomplete replica coverage and simultaneous owner loss from a saved cursor. Run on Linux with Node 24 from the repository root.

```sh
npm ci
cargo build --locked --release --manifest-path native/service/Cargo.toml
node scripts/native-scrub-load.mjs native/service/target/release/forge-service
```

One invocation emits one `native-scrub-load-v1` JSON row after both the measurement and fault checks pass. The fixture uses one strict three-owner group, one router, trusted loopback and private temporary directories under `TMPDIR`. Each store has a 32 MiB logical byte quota. The run has a 90-second ceiling.

## Measurement

The router seeds 256 distinct 64 KiB blobs on all three owners. Each payload is the 64 KiB SHAKE256 expansion of the UTF-8 label `forge-scrub-load-v1/replicated/<index>`, starting at index zero. The healthy scrub completes eight pages of 32 digests. Expected totals are 16,777,216 unique logical bytes and 50,331,648 logical bytes verified across all copies. The checker validates every page's counters, exact continuation and lack of findings against the sorted SHA-256 digest ledger.

Four closed-loop foreground lanes issue singleton `BatchReadBlobs` through the same router and check every successful response byte for byte. Lanes start 17 keys apart, cycle through the seed, keep one request in flight each and wait 2 ms between calls. Each call has a one-second deadline. Before each phase, one successful unmeasured read per lane warms the connections.

The scrub phase runs first. Foreground comparison begins when issuing the second scrub page and ends when the last page exits. The fixture requires at least one successful read per lane wholly inside an individual scrub command in that interval. The following control uses the same reader setup for exactly the observed comparison duration with no scrub running. Fixed order, warmed storage and command launch overhead can influence the comparison.

`scrub` reports full walk duration, per-page durations and throughput in objects/s, unique logical bytes/s and verified-copy logical bytes/s. Those rates include command launch and pagination. `foreground` and `baseline` report completed successes and errors, error codes, verified successes/s and nearest-rank success p50, p95 and p99 in nanoseconds. Requests crossing either measurement boundary are checked and counted separately by lane. Fewer than 100 successful reads flags the corresponding percentile sample. Save repeated rows with the binary revision, hardware and filesystem, and compare paired changes and their range. The fixture measures neither sustained mixed traffic nor physical device I/O.

## Fault and recovery checks

After the timing pair, direct owner uploads add 48 distinct 1 KiB blobs generated from `forge-scrub-load-v1/partial/<index>` using the same expansion rule. Their placement repeats the six masks `001`, `010`, `100`, `011`, `101` and `110`, with the least significant bit corresponding to the first owner. The ledger now contains 304 digests and 72 deliberately missing copies. The original replicated cohort ensures that every owner's initial inventory exceeds a single 128-row input page. Keys found exclusively on each of the two owners selected for failure sort beyond the first saved cursor.

The fixture validates the first 128-row page, stops both owners, and retries its cursor. Scrub must fail without reporting results while two owners are stopped and again after only one has recovered. A replicated foreground key remains readable through the router during the simultaneous outage. After both owners restart on their original ports, the same cursor must cover the remaining 128 and 48 rows with every missing copy attributed to the correct port. Direct batch reads on all three owners verify that the partial copies remain partial. Payload, index and membership file hashes are checked across the timing pair and across each stable fault phase. Restart boundaries are excluded from the file hash comparisons.

The fault run exercises local process loss and a stable partial inventory. A digest absent everywhere remains invisible. Test concurrent insertions, independent host failures and persistent-volume contention before using these results to size a scrub schedule.

## Linux verification

One run used Linux ARM64 7.3.9, four virtual CPUs, 4 GB RAM, tmpfs and Node 24.24.0. Foreground throughput fell from 662 to 635 successes/s during the serial sweep, and p99 rose from 12.53 to 13.69 ms. Both windows completed without errors. The sweep checked 256 objects at 107.7 objects/s. The fault pass detected 72 missing copies, refused both interrupted resumes and finished after rejoin with unchanged files. Repeat on persistent storage before choosing pacing limits.
