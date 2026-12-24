# Repeated extents in complete Store reads

`repeat-extent-v1` measures full `Store::get` reads before and after changing extent verification. The driver uses the existing Store API and runs unchanged against either version. Each case writes one 16 MiB object into a fresh private store, closes it, and then reopens it. The driver checks the actual CDC boundaries and stored segment length against the fixture and verifies every returned byte.

| Pattern | Ordered 256 KiB chunks | Expected segment length | Baseline payload reads per get, modeled | Distinct extent bytes per get |
| --- | --- | ---: | ---: | ---: |
| `same` | One constant block repeated 64 times | 262,144 | 64 | 262,144 |
| `alternating` | Two distinct constant blocks alternating 32 times | 524,288 | 32 | 524,288 |
| `unique` | 64 distinct constant blocks in order | 16,777,216 | 1 | 16,777,216 |

The read-call model is derived from the baseline segment's contiguous-run reader at `dbc31d92566557f2dd70763a81cee81162bb6a89`. The repeated block occupies one extent. Each alternating pair is contiguous, so the baseline can read the pair in one call and then reads it again at the next pair. The unique object is one contiguous run. The baseline model reads 16,777,216 segment bytes per get in all three cases. These are source-derived expectations for segment reads, and the benchmark reports whole-process counters.

The experiment checks whether the candidate can reduce bytes and read calls for repeated extents while preserving a fast path for contiguous unique data and returning all 16 MiB correctly. A reduction in segment reads does not by itself establish a latency improvement.

## Reproduce on Linux

Use the same example file in isolated baseline and candidate checkouts. Record both revisions, the Rust version, kernel, CPU, RAM and filesystem. Build with the locked cached dependencies. The commands below assume separate default target directories. Set `TMPDIR` to a private directory on the filesystem under test.

```sh
cargo test --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example repeat-extent
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example repeat-extent
timeout --kill-after=5s 90s native/service/target/release/examples/repeat-extent
```

Build both binaries before collecting measurements. Run at least six pairs on the same host and filesystem, alternating which revision goes first. Save each run's standard output with its revision and pair number. Each run emits three JSON Lines records and uses one store at a time. The driver cleans up on ordinary exit. A forced stop can leave a private `forge-repeat-extent-*` directory for that run.

## Read the report

- `cold` covers one get after reopen. It is cold for Store verification state. Linux may still have the payload in the page cache after setup.
- `warm` totals cover 32 gets after three additional warmup reads of the same object. Divide its `rchar` and `syscr` by 32 when comparing bytes and calls per get. Latency times `Store::get` itself. The independent byte comparison happens outside that timer. Percentiles use nearest rank. With 32 observations, p95 is sensitive to individual stalls.
- `rchar` and `syscr` are Linux `/proc/self/io` characters read and read calls for the process. The sampler subtracts the first snapshot's actual byte count and one read from the raw delta. It checks that two idle snapshots yield zero adjusted I/O before measuring. The sample includes any other read calls in the same process and excludes page faults and device attribution.
- Segment and index sizes are reported after clean close. Apparent bytes are file lengths. Allocated bytes are filesystem-reported 512-byte blocks. The two represent different quantities and neither measures NVMe writes.

The benchmark targets full reads with deterministic repeated content and a contiguous control. Range reads, verify-only calls, concurrent callers, cold device reads and production workload mix need separate evidence. See [verified range reads](decisions/0010-verified-ranges.md) and the [verification guide](VERIFICATION.md#verified-native-reads).

## Six alternating pairs

The baseline was `dbc31d9` with the same example as the candidate. The release builds ran on Linux ARM64 7.3.9, tmpfs, four virtual CPUs and 4 GiB with Rust 1.101.0. Each row shows median counters per warm get and the median of six within-trial latency percentiles. Every returned byte matched. The fixtures deliberately exaggerate repetition.

| Pattern | rchar before / after | syscr before / after | p50 ms before / after | p95 ms before / after |
| --- | ---: | ---: | ---: | ---: |
| Same | 16777216 / 262144 | 64 / 1 | 27.031 / 0.883 | 27.778 / 0.960 |
| Alternating | 16777216 / 524288 | 32 / 1 | 26.907 / 1.313 | 27.271 / 1.422 |
| Unique | 16777216 / 16777216 | 1 / 1 | 26.989 / 26.993 | 27.255 / 27.311 |

The contiguous control showed no read savings and a small p95 increase. The repeated cases copy previously verified bytes within one returned vector. A local map holds at most 1,024 entries keyed by physical offset, length and SHA-256. Increasing offsets bypass map insertion. No entry survives the read.
