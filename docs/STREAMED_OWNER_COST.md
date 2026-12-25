# Direct owner ByteStream cost

`streamed-owner-cost` runs one direct owner at a time on IPv4 loopback. It uses a fresh private store for every case and enables the dedicated large-owner profile. The supplied executable must be a trusted local Forge build. The example never opens an existing user volume. Use `TMPDIR` to select a filesystem that supports anonymous scratch files, and allow room for the segment, scratch, index, and filesystem overhead. A 128 MiB case can keep 128 MiB of committed segment bytes and another 128 MiB of scratch bytes live at once.

On Linux, build the exact service and driver to measure from the same checkout.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --manifest-path native/service/Cargo.toml \
  --bin forge-service --example streamed-owner-cost

native/service/target/release/examples/streamed-owner-cost \
  native/service/target/release/forge-service --case=16+37 > streamed-16-plus.jsonl

native/service/target/release/examples/streamed-owner-cost \
  native/service/target/release/forge-service > streamed-owner-cost.jsonl
```

The default runs four cases in order. `--case=16` selects the exact 16 MiB buffered boundary. `--case=16+37` selects the first staged size in the workload. `--case=64+37` selects the irregular mid-size body. `--case=128` selects exactly 128 MiB. Requests use the identity ByteStream encoding and repeat a fixed three-frame length pattern with a clipped final frame. A seeded counter generator produces distinct pseudorandom bodies and supports byte comparisons at arbitrary offsets. The client hashes the fixture outside the timed RPCs and uses frame-sized buffers throughout.

Each case measures these phases.

1. **Unique write** sends the new body. The acknowledgement and query must report the exact size. The segment must grow from zero to the object length.
2. **Duplicate write** sends the same body with another session. It must acknowledge the same size with zero segment growth.
3. **Range read** verifies 256 KiB plus 37 bytes from an unaligned midpoint and requires clean terminal status. The segment length must stay unchanged.
4. **Reopened full read** verifies every byte and the full digest after killing and reaping the first owner and reopening with `FORGE_REQUIRE_EXISTING_STORE=1`. The original acknowledgement must be queryable before any replay.
5. **Reopened replay** resends the original session from offset zero. The acknowledgement, subsequent query, and final segment length must still match.

The driver emits a `streamed-owner-cost-v1` workload record and one JSON line per completed case. Keep the exit status with the report. A nonzero exit leaves only earlier completed results and writes the failure to stderr. Readiness, RPCs, and child reaping have deadlines. SIGINT and SIGTERM cancel the run and invoke bounded direct-child cleanup. A child that cannot be reaped leaves its disposable directory for diagnosis.

Each phase records client elapsed nanoseconds, logical bytes sent or verified, segment lengths, and owner RSS and lifetime high-water marks before and after the call. Lifetime high-water marks can carry forward earlier peaks. Startup timings include readiness, client connection, and the capability check. Phase timings include client generation or verification, loopback transport, and the RPC. The fixture hash and status probes have separate timing boundaries from the phases. Timing samples are individual observations.

`proc_io_delta` reports differences from Linux `/proc/PID/io` in the same child. `null` indicates unavailable counters and zero is a reported zero. `rchar` and `wchar` describe bytes counted through process I/O calls. `read_bytes`, `write_bytes`, and `cancelled_write_bytes` follow Linux task accounting. They can differ from device traffic due to page cache, writeback, filesystem behaviour, or other processes. Segment length measures logical file length. Measure physical device bytes and flushes independently on an isolated device. A process restart on the same host leaves kernel caches and the physical failure domain in place.

## Matched one-pass staging results

Three pairs compared release musl owners from control `cde988d` and candidate `1bf7a11`, all driven by the same release `streamed-owner-cost-v1` executable from `1bf7a11`. Each invocation used a fresh local ARM64 Virtualization.framework guest with four vCPUs, 4 GiB RAM, a 768 MiB ext4 volume and Linux `7.3.9-0-virt`. Run order was control, candidate, candidate, control, control, candidate. Each run completed all four cases. The driver checked exact acknowledgements, duplicate and replay without segment growth, range bytes, and full readback after strict reopen. These historical runs requested a kill but did not verify its exit signal. [Reproduction and guest block accounting](LARGE_TRIALS.md#reproduce-the-one-pass-comparison)

Elapsed time is in milliseconds as median [min, max]. The final column gives the median and range of `100 × (candidate − control) / control` calculated within each pair. Negative values indicate shorter elapsed times.

| Case and phase | Control ms | Candidate ms | Paired change % |
| --- | ---: | ---: | ---: |
| 128 MiB unique write | 1450.23 [1425.04, 1456.53] | 1197.97 [1194.69, 1200.53] | −17.62 [−17.75, −15.75] |
| 128 MiB duplicate write | 1148.16 [1137.03, 1162.03] | 883.41 [880.21, 885.65] | −23.34 [−23.78, −22.31] |
| 128 MiB range read | 491.09 [490.59, 496.91] | 489.67 [487.54, 494.69] | −0.45 [−0.62, −0.29] |
| 128 MiB reopened full read | 829.25 [818.80, 853.69] | 816.40 [814.25, 853.18] | −0.56 [−4.37, +2.89] |
| 128 MiB reopened replay | 1149.60 [1134.00, 1157.23] | 881.30 [877.53, 901.20] | −22.62 [−23.34, −22.12] |
| 16 MiB buffered unique write | 199.13 [197.83, 200.51] | 201.59 [196.30, 205.83] | +1.24 [−2.10, +4.05] |
| 16 MiB buffered duplicate write | 98.07 [96.71, 98.50] | 99.13 [95.47, 100.32] | +1.08 [−1.28, +1.85] |
| 16 MiB buffered range read | 1.49 [1.45, 1.67] | 1.51 [1.44, 1.55] | −3.19 [−9.47, +7.20] |
| 16 MiB buffered reopened full read | 92.29 [92.28, 92.61] | 91.87 [91.14, 92.92] | −0.80 [−1.24, +0.68] |
| 16 MiB buffered reopened replay | 66.86 [66.24, 67.32] | 67.05 [66.44, 67.10] | −0.33 [−0.63, +1.23] |

For each 128 MiB unique write, duplicate and reopened replay, process `rchar` fell from 402,653,184 to 268,435,456 bytes. The same phases at 16 MiB + 37 and 64 MiB + 37 bytes each saved exactly one object length in every pair. This agrees with the removal of one full scratch scan. `rchar` is process-wide and has no per-file attribution. The 16 MiB buffered reference and all range and full-read phases had identical `rchar` in both arms. At 128 MiB the unique write still grew the segment by 134,217,728 bytes, and the two replays each grew it by zero. Process `read_bytes` was zero in every measured phase. At 128 MiB, process `write_bytes` was 268,754,944 for the unique write and 134,217,728 for each replay in both arms. `cancelled_write_bytes` was 134,217,728 on each of those phases in both arms.

The results support lower process read work and shorter staged upload times for this fixture. The 16 MiB timings changed in both directions. The 128 MiB reopened full read regressed in one pair, and the 64 MiB + 37 byte reopened full read was 0.38–4.49% slower across the three pairs despite unchanged `rchar`. The unchanged read work and three observations per phase leave read latency differences unresolved. This comparison covers one direct owner per run on one physical host. It leaves concurrent traffic, independent hosts, physical storage cost and production tail latency unmeasured.

Run the deterministic fixture, CLI, and counter checks with:

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --example streamed-owner-cost
```
