# Measure direct-owner read delay under write load

The `streamed-owner-cost contention` trial runs against one dedicated large
owner on IPv4 loopback. It measures scheduled reads alongside either ordinary
durable appends or duplicate uploads with forced filesystem writeback. Every
mode seeds the same 128 MiB repeat object and distinct 256 KiB read object,
warms independent connections and drains before the timed window.

## Run on a disposable Linux volume

Use a private, otherwise idle, whole-device filesystem mounted at a canonical
absolute path distinct from its parent and the root filesystem. It must
support the [large owner's anonymous scratch requirements](LARGE_OBJECTS.md).
Budget 128 MiB plus 256 KiB of seeded payload in every mode. Allow one
128 MiB scratch file for duplicate writes, or up to 512 MiB of added payload
and one 64 MiB scratch file for fresh writes. Leave room for the index and
filesystem overhead. Scoped `syncfs` can write back other dirty files on the
same filesystem. Keep other services, executables, reports and logs off it.

On Linux, build the driver once from the checkout that contains this trial.
Build the two trusted local owner executables from their pinned revisions
with the same locked release toolchain, target and settings.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --example streamed-owner-cost

# From each owner checkout
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --bin forge-service
```

Set `DRIVER`, `BASELINE_OWNER` and `CANDIDATE_OWNER` to absolute executable
paths, `VOLUME` to the disposable mountpoint and `REPORTS` to a new private
directory off that volume. Run one trial at a time. Each invocation uses a
fresh private owner store. After the load drains, the owner strictly
reopens the same store and verifies the full bytes of both seed objects
and every acknowledged unique object.

```sh
set -eu
umask 077
mkdir -- "$REPORTS"
for mode in read write mixed fresh fresh-mixed; do
  for arm in A1 B1 B2 A2; do
    case "$arm" in A*) owner=$BASELINE_OWNER ;; B*) owner=$CANDIDATE_OWNER ;; esac
    prefix=$REPORTS/$mode-$arm
    rc=0
    TMPDIR="$VOLUME" FORGE_COST_BLOCK_STAT=1 \
      "$DRIVER" contention "$owner" --dedicated-volume "$mode" \
      > "$prefix.jsonl" 2> "$prefix.stderr" || rc=$?
    printf '%s\n' "$rc" > "$prefix.exit"
  done
done
```

This gives one ABBA block per mode. Use the same driver binary in every arm.
Record binary revisions and hashes, kernel and filesystem, device, CPU and
memory, guest settings if applicable, and the initial cache and writeback
conditions. Repeat with fresh stores and matched initial conditions per
invocation. Keep stdout, stderr and the recorded exit status for every
attempt. A failed attempt can leave the JSON file empty.
Steady warm reads and post-reopen verification answer different questions.
An owner restart can preserve the kernel page cache.

## Arrival schedule

An eight-second monotonic window sets a common time origin. The driver records
relative times in integer nanoseconds. Read slots are due at `10 × i` ms
and writer slots at `250 + 1000 × i` ms, with both indices starting at zero.

| Mode | Read arrivals | Write arrivals |
| --- | --- | --- |
| `read` | 800 slots, from +0 ms to +7,990 ms at 10 ms intervals | None |
| `write` | None | Eight 128 MiB duplicates, from +250 ms to +7,250 ms at 1 s intervals |
| `mixed` | Same as `read` | Same as `write` |
| `fresh` | None | Eight distinct 64 MiB objects on the same writer schedule |
| `fresh-mixed` | Same as `read` | Same as `fresh` |

- **Reads.** Each arrival requests the full 256 KiB `Blob::variant(256 << 10, 99)`.
  A success verifies the exact bytes through clean stream completion. At most
  eight reads can be outstanding. A slot is late when its next scheduled time
  has arrived and busy when all eight client slots are occupied. An admitted
  read has one second from its original due time to finish. There is no replay
  or catch-up burst. The offered rate is 100 reads/s, up to 200 MiB of logical
  read data over the window. The owner can impose its own lower concurrency
  limits.
- **Writer admission.** One upload can be active. A slot expires at the
  earlier of `1250 + 1000 × i` ms and the eight-second window end. Skip
  expired slots without catch-up. A started upload that fails, times out or
  returns the wrong committed size immediately invalidates the trial. The
  driver stops the schedule on that error and can exit before writing JSON
  for the slot dispositions. Keep stderr and the nonzero exit status as
  evidence of the failure, including when no slot report was emitted.
- **Duplicate writes.** The producer pauses at the 96 MiB gate, runs
  `syncfs` on the dedicated filesystem, then completes the stream and checks
  the acknowledgement within the 35-second RPC deadline. The pause orders
  client events and leaves the owner's persisted offset unknown. Eight
  successes send 1 GiB of logical duplicate traffic with zero expected
  committed segment growth.
- **Fresh writes.** Each slot has a distinct 64 MiB variant. Ordinary
  ByteStream admission runs without a midpoint pause or forced writeback.
  Eight successful appends admit 512 MiB of new logical payload. Compare
  device counters separately from logical payload and segment length.

The schedule bounds arrivals. Completion and cleanup can extend beyond the
eight-second arrival window. The `active` counters include issued work
through completion after the window closes. This post-work, pre-drain
sample and the `through_drain` sample share the same starting counters.
Both exclude strict reopen.

## Read the controls and the paired result

1. Require exit status zero, a complete JSON report and one disposition
   for every scheduled slot before claiming a successful run. For reads,
   keep the late, busy, timed-out, failed and verified-success counts
   alongside the success-only latencies. Credit only complete verified
   reads. Any failed scheduled read, including a skipped slot or timeout,
   disqualifies the run as a latency win. Preserve whatever dispositions and
   timings were emitted for diagnosis. An upload failure, failed reopen or
   unexplained segment growth invalidates the comparison.
2. Compare both mixed modes with `read`. Pair `mixed` with `write` for the
   duplicate-writeback control, and `fresh-mixed` with `fresh` for the ordinary
   durable-write control. Keep those write paths separate in results. Check
   started, completed and skipped writes and their overlap with read activity.
   Compare owner builds only at comparable completed write load and exposure.
3. Use per-trial success-only p50, p95 and p99 with the same latency endpoints
   and quantile method for every arm. Keep scheduling delay and RPC latency
   distinct when both are recorded. Compare paired A/B changes for each mode,
   then report the spread across repeated blocks. Keep individual trials
   visible. Eight hundred scheduled reads provide a limited tail sample, and
   observations in one window share the same owner and workload.
4. Treat skipped arrivals, queueing and timeouts as capacity signals at this
   offered load. They do not size a production device or establish a maximum
   sustainable rate. Compare completed reads per window, write completions,
   and [whole-device byte and flush counters](MEASURING_WRITES.md) alongside
   latency. Device work, scoped writeback, client timing and segment growth
   answer different questions. Use separate measurements for sustained peak
   load, multiple owners, cache misses and physical failure recovery.

## Linux guest measurements

The question was whether an unrelated read had to wait for the upload's
final verification and sync. The [staged view](OWNER_READ_CONCURRENCY.md)
removed the saturated read slots in this trial. It did little to change
the number of device writes. The experiment measured a warm, direct
owner, with no public router, action cache, separate hosts or billing data.

- With ordinary fresh uploads, A completed 3,177 of 3,200 reads. It skipped
  17 for occupied slots and six for lateness. B completed 3,196 and skipped
  four for lateness. Every A trial missed arrivals. The 74.02–78.23 ms
  and 6.96–7.69 ms successful-read p99 ranges are diagnostic only. There
  is no fully successful pair in this mode.
- With repeated uploads and the writeback pause, A completed all 3,200
  reads and B missed one late slot. In pairs 2–4 both sides completed all
  arrivals. Their p99 ranges were 50.16–52.51 ms for A and 6.51–7.19 ms
  for B. Read-only A also missed 24 late slots in one trial. Lateness
  alone cannot isolate owner delay from guest scheduling.
- All writing trials acknowledged all eight writes. Strict reopen verified
  671,350,784 bytes per fresh trial and 134,479,872 otherwise. No issued
  read timed out or returned an error. Read-bearing trials with any skipped
  arrival exited unsuccessfully as required.
- Through the drain there were zero device reads. Fresh trials wrote
  1,056,024 sectors of 512 bytes with 34 flushes each. Mixed fresh runs
  completed 252–255 writes for A and 250–257 for B. Duplicate trials
  counted nine writes and nine flushes but zero sectors written. Read-only
  trials also counted one write and one flush with zero sectors. The
  counters can overlap. Do not sum writes and flushes or infer data bytes
  from operation counts.

### Reproduce the comparison

The driver was `e74daec60ca914f7c82cc8999e767ff7fbb9e11c`. Use
Rust 1.101.0 (4fe83d837), locked release builds with
`--target aarch64-unknown-linux-musl` and the following owner revisions.
Binary SHA-256 values identify the executables used in this run.

| Input | Revision | SHA-256 |
| --- | --- | --- |
| Driver | `e74daec60ca9` | `17d0727ab4810f7751d1685bc556c10254536fe56d3d370d0b6c09ee85dd81ec` |
| A | `2de26adda7b7a99fc81da6ca4558562c6dcfa17d` | `0044ab1fb2d1fcf7f996366494935b0426b6794aece24ccebaffacb6c9861580` |
| B | `7a4f4664bdc6c5d8c6575ad56f130322834959ec` | `d241cb7516d950c6a8d384d8cdc459565a350cc879fdde1f784f0c861429da64` |

Each row used a separate arm64 Linux 7.3.9-0-virt guest with four vCPUs,
4,009,956 KiB MemTotal, a fresh 1,792 MiB virtual disk, ext4 with lazy
inode and journal initialization disabled and a noatime mount. Runs were
serial in the order below. Repeat the command above with one invocation
per guest and follow the row order to match the two blocks and controls.
The later pinned-verifier change and later catalog changes were outside
these measured binaries. The requests here were ordinary ByteStream reads.

### All paired trials in execution order

Times are milliseconds. The first three quantiles measure due time to
completion. RPC p99 starts at issue. Dispatch p99 measures due time to
issue. Each uses nearest rank on verified successes. The overlap column
counts scheduled arrivals during an active write. Upload time is the
median of eight issue-to-completion intervals. The last three columns
are guest device counters from the start of the load through drain.
Busy time is a kernel estimate. Weighted time accumulates outstanding
I/O and can exceed elapsed time. Neither is the duration blocked in the
service's write lock.

| Mode | Pair | Arm | OK/busy/late | Overlap | p50 | p95 | p99 | RPC p99 | Dispatch p99 | Upload | Writes | Busy ms | Weighted ms |
| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| fresh-mixed | 1 | A | 796/4/0 | 216 | 3.05 | 36.41 | 76.45 | 73.36 | 5.12 | 260.34 | 253 | 360 | 2553 |
| fresh-mixed | 1 | B | 800/0/0 | 212 | 2.59 | 5.69 | 6.96 | 2.87 | 5.56 | 267.91 | 252 | 405 | 2942 |
| mixed | 1 | B | 799/0/1 | 288 | 2.93 | 6.15 | 7.18 | 2.61 | 5.84 | 358.67 | 9 | 5 | 10 |
| mixed | 1 | A | 800/0/0 | 292 | 2.78 | 14.81 | 54.06 | 50.51 | 5.16 | 361.41 | 9 | 4 | 7 |
| read | 1 | A | 800/0/0 | 0 | 3.27 | 4.84 | 5.41 | 3.03 | 3.64 | – | 1 | 5 | 11 |
| read | 1 | B | 800/0/0 | 0 | 3.70 | 5.26 | 5.96 | 3.05 | 3.53 | – | 1 | 7 | 14 |
| fresh-mixed | 2 | B | 800/0/0 | 207 | 3.51 | 6.43 | 7.69 | 3.10 | 5.77 | 265.17 | 257 | 342 | 2711 |
| fresh-mixed | 2 | A | 792/5/3 | 209 | 3.49 | 38.56 | 77.43 | 76.22 | 5.59 | 264.33 | 252 | 381 | 2824 |
| mixed | 2 | A | 800/0/0 | 292 | 3.07 | 12.43 | 52.03 | 49.47 | 5.34 | 365.82 | 9 | 5 | 7 |
| mixed | 2 | B | 800/0/0 | 297 | 2.73 | 5.68 | 7.07 | 3.01 | 5.41 | 361.81 | 9 | 6 | 10 |
| read | 2 | B | 800/0/0 | 0 | 3.59 | 4.82 | 5.26 | 3.24 | 2.74 | – | 1 | 4 | 9 |
| read | 2 | A | 800/0/0 | 0 | 4.32 | 5.69 | 6.20 | 3.21 | 3.58 | – | 1 | 7 | 13 |
| mixed | 3 | A | 800/0/0 | 285 | 2.92 | 10.69 | 50.16 | 46.08 | 5.16 | 365.30 | 9 | 4 | 9 |
| mixed | 3 | B | 800/0/0 | 283 | 2.97 | 5.61 | 7.19 | 2.95 | 5.29 | 358.24 | 9 | 4 | 9 |
| fresh-mixed | 3 | B | 796/0/4 | 206 | 3.66 | 6.43 | 7.45 | 3.28 | 5.69 | 262.66 | 255 | 345 | 2486 |
| fresh-mixed | 3 | A | 795/5/0 | 210 | 3.71 | 38.33 | 78.23 | 75.49 | 5.65 | 272.37 | 252 | 389 | 2927 |
| read | 3 | A | 800/0/0 | 0 | 4.43 | 5.76 | 6.19 | 3.29 | 3.58 | – | 1 | 4 | 8 |
| read | 3 | B | 800/0/0 | 0 | 3.19 | 4.66 | 5.40 | 3.22 | 2.94 | – | 1 | 5 | 9 |
| mixed | 4 | B | 800/0/0 | 279 | 2.42 | 5.22 | 6.51 | 2.34 | 5.40 | 351.42 | 9 | 4 | 10 |
| mixed | 4 | A | 800/0/0 | 296 | 2.78 | 14.00 | 52.51 | 51.56 | 5.25 | 375.17 | 9 | 5 | 9 |
| fresh-mixed | 4 | A | 794/3/3 | 214 | 3.66 | 34.60 | 74.02 | 71.04 | 5.78 | 273.38 | 255 | 358 | 2562 |
| fresh-mixed | 4 | B | 800/0/0 | 211 | 3.27 | 6.31 | 7.31 | 3.24 | 5.29 | 264.92 | 250 | 350 | 2456 |
| read | 4 | B | 800/0/0 | 0 | 3.74 | 4.76 | 5.14 | 3.13 | 3.03 | – | 1 | 4 | 11 |
| read | 4 | A | 776/0/24 | 0 | 3.91 | 5.33 | 6.16 | 3.22 | 3.97 | – | 1 | 7 | 13 |
| fresh | 1 | A | – | 0 | – | – | – | – | – | 267.48 | 250 | 337 | 2265 |
| fresh | 1 | B | – | 0 | – | – | – | – | – | 267.04 | 250 | 359 | 2538 |
| write | 1 | B | – | 0 | – | – | – | – | – | 363.34 | 9 | 4 | 7 |
| write | 1 | A | – | 0 | – | – | – | – | – | 364.76 | 9 | 5 | 7 |
| fresh | 2 | B | – | 0 | – | – | – | – | – | 269.73 | 250 | 343 | 2425 |
| fresh | 2 | A | – | 0 | – | – | – | – | – | 269.19 | 256 | 371 | 2631 |
| write | 2 | A | – | 0 | – | – | – | – | – | 362.94 | 9 | 4 | 9 |
| write | 2 | B | – | 0 | – | – | – | – | – | 361.59 | 9 | 3 | 7 |

An earlier unpaired baseline pilot used the same five modes. Its read-only
p99 was 5.63 ms, duplicate mixed p99 was 56.27 ms and fresh mixed p99
was 92.50 ms on 783 successes with 16 busy and one late. The two
writer-only controls completed eight writes each with nine device writes
for duplicates and 250 for fresh data. Keep these separate from the pairs.

The next test should maintain write pressure over more than one retention
cycle and count both rejected arrivals and device operations per successful
build. This guest cannot establish a production queue limit or savings.
