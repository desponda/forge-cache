# Direct owner ByteStream cost

`streamed-owner-cost` runs one direct owner at a time on IPv4 loopback. It uses a fresh private store for every case and enables the dedicated large-owner profile. The supplied executable must be a trusted local Forge build. The example never opens an existing user volume. Use `TMPDIR` to select a filesystem that supports anonymous scratch files, and allow room for the segment, scratch, index, and filesystem overhead. A 128 MiB case can keep 128 MiB of committed segment bytes and another 128 MiB of scratch bytes live at once.

[Exact repeats](LARGE_OBJECTS.md#exact-repeats) can now skip scratch. See
[repeat upload costs](REPEAT_UPLOAD_COST.md) for the matched short trials
and the separate paused writeback experiment. The results below describe
the historical versions named in each section.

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

## Staged transaction group sync

Six pairs compared release owner `65fc18c` with `4dd01ce`. The candidate
writes missing chunks in bounded groups and syncs the complete segment
extent before committing the index and acknowledging. The control syncs
individual append groups. Both arms used the same release driver from
`4dd01ce`, which adds per-RPC block sampling to the driver at `1875e96`.

Each pair used a fresh local ARM64 Linux guest with a 768 MiB image
mounted as ext4 with `noatime` on guest `vda`. Both arms in a pair ran
sequentially on that guest, with separate fresh owner stores for each
case. The kernel was `7.3.9-0-virt`. Odd pairs ran candidate first and
even pairs ran control first. Each arm ran `16+37` then `128`.
All six guests exited zero and produced 24 complete case reports. For
each case the driver required exact committed sizes, verified the
262,181-byte range before SIGKILL, checked status and the full payload
after strict reopen, and checked the segment grew exactly once by the object length.

The staged executable hashes matched across all six pairs.

| Executable | SHA-256 |
| --- | --- |
| Control owner | `636ff81902fe85e12a2719e16db4c9c1f92b17638658afc202c1531def816997` |
| Candidate owner | `a14b5dac1df3dde248d197ce993a79e2025bc3f33f69830d12e906698721ae8a` |
| Shared driver | `63eef19658be22c0a8de2d116a552bd0eb1c0c0c4f969887279fa502a73ffb38` |

Times are median [min, max] in milliseconds. The final column is the
median [min, max] of the six within-pair percentage changes.

| Case | Phase | Control ms | Candidate ms | Paired change % |
| --- | --- | ---: | ---: | ---: |
| 16 MiB + 37 bytes | Unique write | 101.51 [93.83, 104.88] | 69.25 [67.18, 75.90] | −31.35 [−35.57, −19.10] |
| | Duplicate write | 46.19 [44.90, 48.12] | 45.96 [45.22, 47.38] | +0.26 [−6.04, +5.53] |
| | Range read | 18.58 [18.51, 18.77] | 18.61 [18.58, 19.62] | +0.27 [−0.90, +5.75] |
| | Reopened full read | 36.58 [36.18, 36.71] | 36.38 [36.22, 36.98] | −0.13 [−1.27, +1.10] |
| | Reopened replay | 46.02 [45.80, 46.32] | 46.66 [45.56, 49.11] | +1.74 [−1.11, +6.43] |
| 128 MiB | Unique write | 686.83 [653.90, 714.97] | 434.94 [423.11, 461.29] | −36.67 [−40.22, −30.91] |
| | Duplicate write | 374.70 [365.63, 381.92] | 381.19 [365.89, 405.91] | +1.50 [−3.57, +11.02] |
| | Range read | 144.30 [143.83, 144.57] | 144.66 [143.90, 164.14] | +0.24 [−0.21, +13.53] |
| | Reopened full read | 287.49 [286.44, 289.03] | 287.48 [286.95, 290.87] | 0.00 [−0.68, +1.35] |
| | Reopened replay | 359.95 [358.08, 365.42] | 360.64 [358.29, 363.07] | +0.36 [−1.22, +1.23] |

Unique writes were faster in every pair. Duplicate and reopened replay
timings moved in both directions. The 128 MiB range was slower in five
pairs, with a worst observed change of +13.53%. Process `rchar` was
unchanged in every phase relative to its paired control.

| Unique write | Control guest write bytes | Candidate guest write bytes | Paired change in bytes | Guest flushes control → candidate |
| --- | ---: | ---: | ---: | ---: |
| 16 MiB + 37 bytes | 16,975,872 [16,973,824, 16,977,920] | 16,879,616 [16,875,520, 16,879,616] | −96,256 [−102,400, −94,208] | 12 → 4 |
| 128 MiB | 135,245,824 [135,245,824, 135,245,824] | 134,467,584 [134,459,392, 134,467,584] | −778,240 [−786,432, −778,240] | 68 → 4 |

The flush counts were identical within each arm and case. Across all
sampled RPC windows, guest reads were zero. Duplicate, range, reopened
full read and reopened replay also showed zero guest writes and flushes.
Duplicate and replay still charged owner task writes for scratch, with
matching cancelled-write bytes in the process counters.

`guest_block` brackets each RPC with whole-device counters in 512-byte
accounting sectors. The samples omit setup, explicit inter-case `sync`
calls and I/O that completes outside the window. Traffic from other
work or earlier phases can land inside it. Guest flush completions can
differ from application sync calls and cannot establish host write
amplification or device endurance. Strict reopen after process loss
kept the guest page cache and physical failure domain. These serial
pairs leave concurrency, tail latency at load, and power-loss recovery
unmeasured.

### Reproduce the grouped-sync pairs

Build `forge-service` offline in checkouts at `1875e96` and `4dd01ce`
using the same release ARM64 Linux musl toolchain and locked dependencies.
Use `1875e96` as the public control. The measured control `65fc18c` was
a local revision that differed only in the churn example and a retention
test. Its serving code and dependency locks match `1875e96`. Record fresh
executable hashes for each run.
Build `streamed-owner-cost` once at `4dd01ce` with the same settings.

```sh
# Both owner revisions
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --target aarch64-unknown-linux-musl --manifest-path native/service/Cargo.toml \
  --bin forge-service
# Driver at 4dd01ce
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --target aarch64-unknown-linux-musl --manifest-path native/service/Cargo.toml \
  --example streamed-owner-cost
```

Stage both executables and the shared driver on the read-only guest
share. Boot each pair from a fresh image with the dedicated ext4 volume
mounted at `/data`. Set `FIRST_OWNER` and `SECOND_OWNER` to the two
owner executables in the order above and `DRIVER` to the shared driver.
Keep the guest configuration matched and record the vCPU and memory
settings alongside each guest log and exit status.

```sh
set -eu
export TMPDIR=/data FORGE_COST_BLOCK_STAT=1
for owner in "$FIRST_OWNER" "$SECOND_OWNER"; do
  printf 'Owner %s\n' "$owner"
  for size in 16+37 128; do
    sync
    "$DRIVER" "$owner" "--case=$size"
  done
done
sync
```

Match the service hash in every workload row to the staged executable.
Compare each case across arms within its guest pair. Keep the
`guest_block.before` and `guest_block.after` arrays with the report so
the reported byte and flush deltas can be checked.

Run the deterministic fixture, CLI, and counter checks with:

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --example streamed-owner-cost
```
