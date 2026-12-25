# Serial and parallel live scrub under foreground reads

The Rust v2 load driver compares serial and parallel [scrub](SCRUB.md) on the same healthy inventory. Each mode has its own equal-duration foreground-only control. The fixture also exercises incomplete replica coverage and simultaneous owner loss from a saved cursor. Run from the repository root on Linux with cached Cargo dependencies and release builds.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example scrub-replay
service=native/service/target/release/forge-service
native/service/target/release/examples/scrub-replay "$service" serial-first
native/service/target/release/examples/scrub-replay "$service" parallel-first
```

One invocation emits one `native-scrub-load-v2` JSON row after both modes and the fault checks pass. The fixture uses one strict three-owner group, one router, trusted loopback and private temporary directories under `TMPDIR`. Each store has a 32 MiB logical byte quota. The run has a 90-second ceiling. Alternate the two orders on fresh runs to observe cache-warmth and run-order effects.

Record the driver with each row. The Rust client uses tonic, and page durations include the supervisor's polling time to observe child exit. Compare timings collected with the same driver.

## Opt-in and bounds

Set `FORGE_SCRUB_PARALLEL=1` on the `scrub` process to allow three concurrent verified reads of one digest. Unset and `0` both select serial reads. Each concurrent read has its own buffer and must independently verify the full ByteStream reply. The aggregate client payload buffer capacity is at most 16 MiB. A digest larger than 5,592,405 bytes uses one serial buffer. The process drops the previous buffers before switching modes. Transport buffers and owner-side reads have their own limits. The option leaves the inventory page, cursor format, per-digest pacing and deadline unchanged.

Run the Rust scrub contract in both modes to verify missing and corrupt replica reports, read-only behavior and successful retry. Use a release build to match the service profile used by the timed driver. Use the load driver to collect timing samples. The Rust tests check the exact buffer boundary, independent buffers, fallback for the next byte, and switching back to a small digest. A barrier-controlled test requires three reads to start together and verifies that a transport error drops both pending siblings.

```sh
cargo test --locked --manifest-path native/service/Cargo.toml --bin=forge-service frontend::cluster::scrub::tests
FORGE_SCRUB_PARALLEL=0 cargo test --locked --release --manifest-path native/service/Cargo.toml --test scrub_contract
FORGE_SCRUB_PARALLEL=1 cargo test --locked --release --manifest-path native/service/Cargo.toml --test scrub_contract
```

## Measurement

The router seeds 256 distinct 64 KiB blobs on all three owners. Each payload is the 64 KiB SHAKE256 expansion of the UTF-8 label `forge-scrub-load-v1/replicated/<index>`, starting at index zero. The healthy scrub completes eight pages of 32 digests. Expected totals are 16,777,216 unique logical bytes and 50,331,648 logical bytes verified across all copies. The checker validates every page's counters, exact continuation and lack of findings against the sorted SHA-256 digest ledger.

Four closed-loop foreground lanes issue singleton `BatchReadBlobs` through the same router and check every successful response byte for byte. Lanes start 17 keys apart, cycle through the seed, keep one request in flight each and wait 2 ms between calls. Each call has a one-second deadline. Before each phase, one successful unmeasured read per lane warms the connections.

Within each mode the scrub phase precedes its control. Foreground comparison begins when issuing the second scrub page and ends when the last page exits. The fixture requires at least one successful read per lane wholly inside an individual scrub command in that interval. The following control uses the same reader setup for exactly the observed comparison duration with no scrub running. The 64 KiB workload fits under the parallel threshold. Large-object fallback performance requires a separate workload.

Under each `cases` entry, `scrub` reports full walk duration, per-page durations and throughput in objects/s, unique logical bytes/s and verified-copy logical bytes/s. Those rates include command launch and pagination. `foreground` and `baseline` report completed successes and errors, error codes, verified successes/s and nearest-rank success p50, p95 and p99 in nanoseconds. Requests crossing either measurement boundary are checked and counted separately by lane. Fewer than 100 successful reads flags the corresponding percentile sample. Save repeated rows with the binary revision, hardware and filesystem, then compare scrub throughput and each mode's latency change relative to its own control. Sustained mixed traffic and physical device I/O remain open.

## Fault and recovery checks

After the timing pair, direct owner uploads add 48 distinct 1 KiB blobs generated from `forge-scrub-load-v1/partial/<index>` using the same expansion rule. Their placement repeats the six masks `001`, `010`, `100`, `011`, `101` and `110`, with the least significant bit corresponding to the first owner. The ledger now contains 304 digests and 72 deliberately missing copies. The original replicated cohort ensures that every owner's initial inventory exceeds a single 128-row input page. Keys found exclusively on each of the two owners selected for failure sort beyond the first saved cursor.

The fixture requires identical first-page reports and cursors from serial and parallel scrub. It stops both owners and retries the serial cursor in parallel mode. Scrub must fail without reporting results while two owners are stopped and again after only one has recovered. A replicated foreground key remains readable through the router during the simultaneous outage. After both owners restart on their original ports, the same cursor must cover the remaining 128 and 48 rows with every missing copy attributed to the correct port. Direct batch reads on all three owners verify that the partial copies remain partial. Payload, index and membership file hashes are checked across both timing cases and each stable fault phase. Restart boundaries are excluded from the file hash comparisons.

The fault run exercises local process loss and a stable partial inventory. A digest absent everywhere remains invisible. Test concurrent insertions, independent host failures and persistent-volume contention before using these results to size a scrub schedule.

## Historical Node v2 measurements

The two recorded v2 runs in opposite orders used the [shared-fill test environment](RAM_LOAD.md#linux-shared-fill-measurements). Serial scrub verified 95.8 and 170.9 objects/s. Parallel scrub verified 188.0 and 191.6 objects/s. Foreground p99 with serial scrub varied from 4.23 to 24.57 ms and with parallel scrub from 4.47 to 4.95 ms. The large order effect and short windows limit the comparison. Both modes passed interrupted cursor recovery. Keep parallel reads opt-in until measured on persistent storage.

## Earlier serial-only measurement

One run used Linux ARM64 7.3.9, four virtual CPUs, 4 GB RAM, tmpfs and Node 24.24.0. Foreground throughput fell from 662 to 635 successes/s during the serial sweep, and p99 rose from 12.53 to 13.69 ms. Both windows completed without errors. The sweep checked 256 objects at 107.7 objects/s. The fault pass detected 72 missing copies, refused both interrupted resumes and finished after rejoin with unchanged files. Repeat on persistent storage before choosing pacing limits.
