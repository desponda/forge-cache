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

On `da5fbae`, an isolated four-CPU ARM64 Linux guest with a 2 GiB tmpfs passed both profiles. Two alternating 4,096-object pairs scanned 10,239 source rows and moved 2,048 objects per cutover. Cold elapsed times were 65.7 and 64.7 ms. Prefilled times were 34.4 and 33.8 ms. One 32,768-object pair scanned 81,917 rows and moved 16,384 objects. Cold and prefilled elapsed times were 399.2 and 198.5 ms, with observed high-water RSS of 46,332 and 39,536 KiB. These runs validated the fixture before the paired comparison.

## Paired stopped-source presence views

Five alternating revision pairs ran in separate four-CPU ARM64 Linux guests with a 2 GiB tmpfs. Within each revision, the cold profile ran before the prefilled profile. Each command used the same `growth-index-cost-v1` executable from `24244bd` with arguments `SERVICE 32768 1`. Both service binaries were built with `CARGO_BUILD_JOBS=1 cargo build --release --locked --offline --target aarch64-unknown-linux-musl --bin forge-service`.

- Baseline was `da5fbaedf4ab21a988485644889ea21d8c8027e3`.
- Candidate was `c5de84a98a6a5aafcd7b378b37cf5a4f854cf8b9` plus the uncommitted tracked `growth.rs` changes. The SHA-256 of `git diff --binary HEAD` was `c5f1c7e548ad3360f94885a278015bc366f12d393c0dfc79e51a5489076a1796`. The stopped migration reused a source presence view per member for source deduplication and destination verification.
- Fixture SHA-256 was `770c2629d1a5e9d8719eb95c402fb0bd8a4afcaf63b71ad3cb1b0869431e0813`. All 20 cutovers verified exact reopened bytes, absence, audits, membership and the authority receipt.

| Profile | Generation | Source rows scanned | Moved objects | Logical bytes | Copies | Caught up |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Cold | 2 | 81,917 | 16,384 | 1,048,576 | 3 | 16,384 |
| Prefilled | 2 | 81,917 | 16,384 | 1,048,576 | 3 | 0 |

The paired changes are medians of the five individual candidate-to-baseline changes. CPU ticks sum process user and system ticks for each run.

| Profile | Elapsed p50, baseline → candidate | Paired elapsed change, p50 [min, max] | CPU ticks p50, baseline → candidate | Paired CPU change, p50 [min, max] | HWM p50 KiB, baseline → candidate |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cold | 362.55 → 318.72 ms | −10.04% [−15.02%, −4.35%] | 35 → 31 | −11.76% [−13.89%, −5.71%] | 46,200 → 45,812 |
| Prefilled | 182.98 → 142.55 ms | −22.19% [−27.06%, −20.69%] | 17 → 13 | −23.53% [−27.78%, −18.75%] | 39,532 → 39,348 |

| Pair | Revision order | Cold elapsed ms | Cold CPU ticks | Prefilled elapsed ms | Prefilled CPU ticks |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Baseline first | 430.55 → 381.18 | 42 → 37 | 216.77 → 161.02 | 20 → 15 |
| 2 | Candidate first | 352.39 → 318.72 | 34 → 31 | 180.07 → 142.82 | 17 → 13 |
| 3 | Baseline first | 370.14 → 314.55 | 36 → 31 | 188.50 → 137.49 | 18 → 13 |
| 4 | Candidate first | 351.00 → 315.76 | 34 → 30 | 177.42 → 138.05 | 16 → 13 |
| 5 | Baseline first | 362.55 → 346.78 | 35 → 33 | 182.98 → 142.55 | 17 → 13 |

Arrows show baseline to candidate in every row. The seven process I/O counters were identical within each profile across all runs.

| Profile | rchar | wchar | syscr | syscw | read_bytes | write_bytes | cancelled_write_bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Cold | 40,422,713 | 53,485,808 | 71,957 | 59,524 | 0 | 0 | 0 |
| Prefilled | 36,715,860 | 4,843,180 | 55,317 | 43 | 0 | 0 | 0 |

Elapsed time and CPU fell in all five pairs for both profiles. The equal process I/O counts are consistent with reduced CPU work per metadata probe. The fixture does not count individual index probes. These five tmpfs pairs cover one small-object union and a single stopped placement change. CPU ticks are coarse and sampled HWM is approximate. The results leave persistent-device behavior, interrupted cutovers and larger multi-group deployments unmeasured.
