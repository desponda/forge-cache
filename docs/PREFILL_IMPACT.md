# Foreground read impact during live prefill

This paired fixture measures single-host contention between CAS reads and [live prefill](VERIFICATION.md#live-prefill). It also checks that stopped reconciliation catches new writes behind a saved cursor. Run on Linux from the repository root.

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example prefill-replay
bin=native/service/target/release
timeout -k 5 240 "$bin/examples/prefill-replay" "$bin/forge-service"
```

One invocation emits one JSON row with workload `native-prefill-impact-v1`. Stores are disposable private directories under `TMPDIR`. Use the same build, host, filesystem and client configuration across runs. Record those details with the raw rows. Compare paired changes and their range over repeated invocations. The fixture always runs the baseline first, so cache warmth and run order can affect the comparison.

Use one driver revision for both sides of a timing comparison. The Rust driver retains the original corpus and cursor assertions. Tonic and Tokio now handle foreground calls and deadlines. The process monitor polls for exit every 10 ms, which can affect command durations. Treat earlier JavaScript timing results as historical.

## Read windows

Two groups of three loopback owners start with 512 distinct SHA-256 blobs of 64 KiB each. Each source group starts with 128 blobs that move and 128 that stay when a third group of weight two joins. The client computes expected assignments from the digest buckets and independently sorted placement ranks. Source enumeration is enabled on the six owners for both windows.

After seeding and verifying the initial data, four closed-loop lanes issue singleton `BatchReadBlobs` calls through the same router. Two lanes cycle through each source group's keys. Each lane has one outstanding call and a one-second deadline. Successful replies must match the requested digest and exact bytes. The baseline runs for two seconds with no copy. The second window starts after the staging member's `payload.v1.seg` first grows. The prefill process must remain alive through the window boundary, and the measured segment length must increase between the two boundaries. The segment lengths witness transfer progress. They do not measure durable or device writes.

Each window reports completed successes, errors by RPC or item status, verified successes per second, and nearest-rank p50, p95 and p99 for completed successes in nanoseconds. The elapsed time is the observed clock interval between the foreground start and the timer callback. Samples include client decode and verification. Requests that finish after the boundary are checked and reported as late successes or errors by lane. They are excluded from the timed statistics. Fewer than 100 successful samples flags the percentiles as insufficient. Startup, overlap and payload verification failures cause a nonzero exit.

## Resume and cutover

At 2 MiB/s of logical source traffic, the first prefill pass copies 224 blobs (14 MiB), leaving a cursor in the second source group. With the original router still up, the fixture writes eight moving blobs to the first group and verifies their bytes. A second pass resumes at the saved cursor and copies the remaining 32 seed blobs (2 MiB). The stopped `finish-growth` command must catch exactly the eight late blobs (512 KiB) and account for 264 moved blobs (16.5 MiB) per destination replica. After restart, the router must return all 520 payloads. Each new owner must return the exact 264 predicted payloads and miss the 256 that stay behind. Command timings exclude shutdown, startup and the audit.

The two-second runs exercise warm reads on a small, deterministic data set with one copy rate and no concurrent writes in the timed windows. They leave sustained mixed traffic, per-device bandwidth, disk pressure, interrupted cutover, independent node failures and production latency budgets open. Compare results on the intended storage class before sizing a maintenance rate.
