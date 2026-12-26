# Disk work for a repeated large upload

An [exact repeat](LARGE_OBJECTS.md#exact-repeats) leaves the payload
segment unchanged. The question is whether avoiding temporary files
buys device capacity. On this guest it depended on *when* the filesystem
wrote dirty pages. Normal short runs had equal median write counts.
Forcing a flush with the upload still open exposed 85 avoidable guest
writes at the median. Neither run measures builds per machine or cost.

## Why keep checking the whole upload?

A digest lookup cannot establish what arrived, how the sender ended
the stream or whether the resident data is still readable. Recompute
the digest and canonical chunk layout while consuming frames, then
verify the resident data before success. Reject a failed check without
publishing anything. This saves a temporary write and a reread while
preserving full payload verification. It still costs network traffic,
CPU and reads under the store guard. A busy index can send even an
exact repeat through the original path. The [capacity budget](LARGE_OBJECTS.md#capacity-and-transfer-cost)
still covers two full scratch files.

## Paused writeback

One unprivileged client seeded a fresh owner, drained the dedicated
filesystem and started the same 128 MiB upload again. After yielding
100,699,086 bytes to the client transport, the stream withheld the next
frame, ran `syncfs` on the pinned mount, then resumed. The prefix
counts bytes handed to the transport. It imposes no assumption about how
many bytes the owner had consumed. After the exact acknowledgement the
driver drained the filesystem again, killed and reaped the owner,
required a strict restart and verified every byte. The owner segment
stayed at 134,217,728 bytes. This is a controlled writeback intervention.
It does not simulate a particular rate of cache misses or Linux memory
pressure.

Five matched pairs ran in AB, BA, AB, BA, AB order. Entries are medians
[min, max] for each arm. Device deltas cover the interval between the
end of the seed drain and the end of the second drain, including any
activity from other tasks on this device. RPC time includes the pause
and excludes the final drain. All ten full reads after restart passed.

| Measurement | A, staged | B, exact repeat |
| --- | ---: | ---: |
| Write completions | 87 [87, 87] | 2 [2, 2] |
| Bytes in written sectors | 100,831,232 [100,831,232, 100,831,232] | 0 [0, 0] |
| Flush completions | 6 [6, 6] | 2 [2, 2] |
| Device busy ms | 102 [95, 103] | 4 [3, 5] |
| Weighted I/O ms | 3,268 [3,037, 3,418] | 9 [6, 11] |
| Paused sync ms | 94.22 [87.23, 96.36] | 4.49 [3.16, 5.48] |
| Duplicate RPC ms | 469.06 [464.55, 478.93] | 334.76 [332.49, 341.35] |

The two write completions with zero sectors illustrate why byte counts
alone are insufficient. Report flushes separately. Adding them to write
completions can double-count work. Busy time alone cannot prove saturation
on a parallel device. Weighted time includes concurrency and can exceed
elapsed time. See the [Linux I/O counters](https://www.kernel.org/doc/html/latest/admin-guide/iostats.html).

An earlier five pairs at driver `14ca0bea` had median writes 87 vs 2,
busy time 101 vs 4 ms and upload time 467.04 vs 339.98 ms. The slowest
candidate took 440.67 ms. We reran all pairs after fixing runtime shutdown
when a kernel flush stalls. A timed-out flush can still be executing in
the kernel. The driver holds the directory and descriptor for that worker
and does not schedule another flush on failure. Always retain a guest
supervisor deadline and treat timeouts as failures.

## Ordinary uploads

The default [four-case trial](STREAMED_OWNER_COST.md) used the same
owner binaries. In five eager-initialized pairs (BA, AB, BA, AB, BA)
both arms had 240,713,728 bytes written, 5 read completions and 90
flushes in each whole run. A had 224 write completions in every run.
B had 224 in four and 226 in one. Those snapshots bracket **all four
cases**, including setup, teardown and a final drain.

For the 128 MiB duplicate alone, owner task `rchar` fell from 256 to
128 MiB. Both `write_bytes` and `cancelled_write_bytes` fell from
128 MiB to zero. The staged implementation discarded the temporary file
before most dirty pages reached the device. These process counters do
not establish device savings.

Cases give MiB with any extra bytes after the plus sign. Times are
median [min, max] ms. Each paired change is 100 × (B / A − 1) before
taking the median and range. The final column counts pairs where B
finished sooner. The buffered control and several reads varied in both
directions. The first unique write above 16 MiB regressed by up to
28.25%. The consistent improvement here is on the larger repeats.

| Case | Phase | A ms | B ms | Paired change % | B faster |
| --- | --- | ---: | ---: | ---: | ---: |
| 16 | unique write | 57.08 [53.89, 61.58] | 54.09 [53.28, 56.24] | -5.47 [-13.48, 4.13] | 3/5 |
|  | duplicate write | 31.38 [28.35, 36.58] | 29.44 [29.11, 31.08] | -6.17 [-15.04, 5.54] | 3/5 |
|  | range read | 0.90 [0.75, 0.95] | 0.80 [0.75, 0.85] | -9.77 [-19.02, 0.19] | 4/5 |
|  | reopened full read | 28.21 [27.25, 29.44] | 28.19 [27.57, 28.75] | -1.08 [-4.77, 5.50] | 3/5 |
|  | reopened replay | 24.79 [24.19, 26.11] | 24.79 [23.97, 28.15] | -0.89 [-7.32, 14.48] | 3/5 |
| 16+37 | unique write | 69.58 [68.05, 77.10] | 70.05 [68.14, 88.78] | 0.68 [-5.27, 28.25] | 2/5 |
|  | duplicate write | 45.92 [45.79, 46.33] | 43.92 [41.32, 49.64] | -4.08 [-10.81, 7.49] | 3/5 |
|  | range read | 18.71 [18.62, 18.80] | 19.04 [18.60, 19.37] | 1.25 [-0.56, 3.32] | 2/5 |
|  | reopened full read | 37.49 [37.24, 37.61] | 37.34 [36.59, 39.33] | -0.07 [-2.71, 4.91] | 3/5 |
|  | reopened replay | 46.40 [46.05, 47.09] | 42.17 [41.78, 44.82] | -9.07 [-10.89, -2.66] | 5/5 |
| 64+37 | unique write | 228.96 [224.37, 236.56] | 230.28 [226.62, 235.85] | -0.98 [-2.17, 5.11] | 3/5 |
|  | duplicate write | 184.95 [184.25, 196.73] | 165.12 [164.86, 165.40] | -10.71 [-16.20, -10.38] | 5/5 |
|  | range read | 72.84 [72.76, 73.56] | 73.12 [72.83, 78.29] | 0.48 [-0.99, 7.23] | 1/5 |
|  | reopened full read | 145.28 [144.31, 154.00] | 146.12 [144.95, 148.47] | 0.36 [-4.02, 2.52] | 2/5 |
|  | reopened replay | 182.63 [180.97, 183.95] | 165.47 [164.09, 180.54] | -8.56 [-10.24, -1.86] | 5/5 |
| 128 | unique write | 431.63 [429.23, 433.60] | 427.94 [426.09, 441.33] | -0.66 [-1.37, 2.82] | 4/5 |
|  | duplicate write | 372.62 [369.70, 382.31] | 332.09 [331.16, 337.18] | -10.78 [-13.38, -8.80] | 5/5 |
|  | range read | 144.80 [144.59, 144.98] | 144.81 [144.42, 150.21] | 0.16 [-0.39, 3.80] | 2/5 |
|  | reopened full read | 288.75 [288.50, 298.08] | 289.36 [288.68, 296.19] | 0.28 [-3.15, 2.66] | 1/5 |
|  | reopened replay | 365.39 [361.98, 380.03] | 328.80 [326.65, 342.84] | -10.02 [-13.48, -6.17] | 5/5 |

The first three exploratory pairs (AB, BA, AB) used default ext4
initialization. Whole-run written MiB for A/B were 229.56/257.57,
229.56/229.56 and 257.55/257.55. Filesystem initialization can overlap
the workload. We separated these runs and disabled lazy initialization
for both arms in the five controlled pairs of each experiment.

## Reproduce on disposable volumes

Use trusted local builds with locked dependencies. Each trial here
used a fresh offline ARM64 Linux 7.3.9-0-virt guest, 4 vCPUs, 4 GiB
RAM and a blank 1,792 MiB ext4 filesystem on one virtual disk,
mounted at `/scratch` with `noatime`. Provision the scratch filesystem
with `lazy_itable_init=0,lazy_journal_init=0` in the guest image builder.
Use a separate root filesystem for binaries and logs. Keep the mount
private and writable by the trial user. `syncfs` affects **everything
on this filesystem**. Never share it with another workload.

Build from the indicated commits in clean checkouts. Use
`cargo build --locked --offline --release --target aarch64-unknown-linux-musl --manifest-path native/service/Cargo.toml`
with `--bin forge-service` or `--example streamed-owner-cost`.
Compiler and build paths can change the hashes.

| Input | Source | Measured executable SHA-256 |
| --- | --- | --- |
| A | `ee3aa7b736a509c5ef8ebe11c5123e8313f2c159` | `3e4e03fa7f8b737b80703342f46533da918c178078fc16e6d0ae3d007bdb9084` |
| B | `2de26adda7b7a99fc81da6ca4558562c6dcfa17d` | `0044ab1fb2d1fcf7f996366494935b0426b6794aece24ccebaffacb6c9861580` |
| Default driver | `ee3aa7b7` | `eb559afa7523208a81f3a1057c63371067dd101699ee495a317693735c06e576` |
| Paused driver | `5a266d455f8ac60f8db17ef33a09f23ea215a757` | `7e110a250b1b0ed1c775c79eccb1483d4a885f78ceb38470fd2e6b0657a58c33` |

Stage the selected driver and owner under `/tools`. Use **one** invocation
per fresh guest. Only the paused command requires the explicit
`--dedicated-volume` acknowledgement.

```sh
export TMPDIR=/scratch FORGE_COST_BLOCK_STAT=1
timeout -k 8 180 /tools/streamed-owner-cost writeback /tools/forge-service --dedicated-volume
```

Require exit zero, a single `paused-owner-writeback-v1` report, the
intended service hash and a complete strict read. In
`block_windows.through_drain`, subtract `before` from `after` for
fields 5, 7, 10, 11 and 16 (one-based). Multiply field 7 by 512 for
bytes. Divide `pause.sync_ns` and `timing.duplicate_ns` by 1,000,000
for milliseconds.

For each ordinary guest, the supervisor recorded
`/sys/class/block/vda/stat` after draining the guest immediately
before and again after this command. Use the actual scratch device.
Keep the four cases and their phase windows together.

```sh
export TMPDIR=/scratch FORGE_COST_BLOCK_STAT=1
timeout -k 8 180 /tools/streamed-owner-cost /tools/forge-service
```

These are guest block completions on one host. The remaining questions
are how frequently exact repeats coincide with writeback, what happens
to unrelated reads during uploads and how many operations a successful
build requires across owners, routers and metadata.
