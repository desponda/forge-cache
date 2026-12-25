# Stopped growth index cost

`growth-index-cost-v1` measures the real `grow` and `finish-growth` CLI commands. It replays the same source union into empty targets and into targets containing every moving object on all three members. This makes the prefilled profile sensitive to repeated index probes even when the stopped phase has no catch-up payload writes.

Build both binaries in release mode on Linux with dependencies cached.

```sh
CARGO_BUILD_JOBS=1 cargo build --release --locked --offline \
  --manifest-path native/service/Cargo.toml --bin forge-service --example growth-index-cost
bin=native/service/target/release
TMPDIR=/dev/shm timeout 125s "$bin/growth-index-cost" "$bin/forge-service" 4096 2 > growth-index.json
```

The positional arguments are the service binary, an even object count from 256 to 32,768, and one to five pairs. The defaults are 4,096 objects and one pair. Use 32,768 objects and one pair for a wider index on the same host. The first pair runs cold then prefilled. The next pair reverses the order. Each run starts from fresh private directories. The harness uses no listeners.

For a code comparison, build the service at each revision in separate checkouts and run both using the same benchmark executable, storage, object count and pair count. Alternate baseline and candidate ordering across repetitions. Save the full service revision, binary hashes, hardware and filesystem with the reports. Match `workload`, `fixture_sha256`, object count and every growth counter before calculating timing differences within a profile. Cold and prefilled runs differ in catch-up work, so report them separately.

## Workload and checks

One existing triple adds another triple at equal weight. An independent full ranking of the 65,536 placement buckets selects exactly half of the fixture's objects to move. Each object is 64 bytes. The source replica masks deliberately include both duplicate objects and objects present only on the last source. The fixture uses bounded batches to seed the actual Store. It constructs the enrolled directory and, for the prefilled mode, the stage identities and markers corresponding to a complete prefill. This represents the stopped input state. It excludes online prefill, network activity and readiness from the measurement.

- Both profiles must report generation 2, the exact physical source row count, the same distinct moving objects and logical bytes, and three copies.
- The cold profile must catch up every moving object. The prefilled profile must catch up zero objects.
- After each command, reopen every store. Check exact bytes and absence against the expected replica masks, counts and store audit. Verify unchanged base placement, committed generation and ordered member identities, new group weight and ports, membership checksum, and authority receipt.

The measured interval runs from child spawn to observed exit. It excludes preparation, reopening and the independent oracle. The report includes elapsed nanoseconds, Linux process CPU ticks and I/O totals before reaping, and sampled peak high-water RSS in KiB. A short process can have no RSS sample. CPU ticks are coarse, I/O counts are process counters, and tmpfs results provide no device traffic measurement. Child output is bounded to 8 KiB per pipe. The harness checks a 120-second overall deadline and a 30-second per-command limit. The outer timeout also covers any synchronous fixture operation. Every store is limited to 16 MiB and 32,768 objects and parts. The benchmark does not exercise interrupted publication, persistent-volume recovery or multiple hosts.

## Baseline check

On `da5fbae`, an isolated four-CPU ARM64 Linux guest with a 2 GiB tmpfs passed both profiles. Two alternating 4,096-object pairs scanned 10,239 source rows and moved 2,048 objects per cutover. Cold elapsed times were 65.7 and 64.7 ms. Prefilled times were 34.4 and 33.8 ms. One 32,768-object pair scanned 81,917 rows and moved 16,384 objects. Cold and prefilled elapsed times were 399.2 and 198.5 ms, with observed high-water RSS of 46,332 and 39,536 KiB. These baseline runs validate the fixture and leave revision-to-revision timing comparisons open.
