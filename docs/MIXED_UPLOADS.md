# Sharing a commit across upload methods

A standard owner can share one payload sync and one immediate index
commit across a ByteStream write and a singleton BatchUpdateBlobs
request. This targets new, unrelated outputs arriving together. Each
caller still receives its own result after storage completes.

## Admission and failure

Only work already waiting at the front of the writer queue can join.
Take at most four calls, each with one prevalidated, nonempty object,
up to 3 MiB in total. Require both methods. Never wait to fill the group.
Keep the existing permits and borrow payloads from the queued requests.

The owner checks the format, retention and free-space settings, object,
part and byte capacity, existing keys, and existing or shared chunks
before mutating storage. A read-only decline restores the original order
ahead of new arrivals and uses ordinary dispatch. A storage error ends
the attempt for every participant. No caller gets an automatic replay
after an ambiguous write. This trades some error isolation for fewer
syncs when requests overlap. The owner still checks recovery on reopen.

A committed group can serve several clients. A single request and a
queue containing only one upload method keep their original paths. The
[upload counters](decisions/0004-rust-reapi.md) report attempted work.
Use the block device for the actual number of writes and flushes.

## Reproduce the guest comparison

Build the release service at control `057ca19f` and candidate
`4b1b2405`. Build the driver once at the candidate. Use the same
locked toolchain, target and compiler settings for both owners.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --target aarch64-unknown-linux-musl --manifest-path native/service/Cargo.toml \
  --bin forge-service
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --target aarch64-unknown-linux-musl --manifest-path native/service/Cargo.toml \
  --example streamed-owner-cost
```

Run each case in its own ARM64 Linux guest. Use a fresh dedicated ext4
filesystem on a separate virtual block device for the private temporary
directory. Keep the system image, mount options, CPU and RAM identical.
Place the programs and output outside the measured filesystem. Set
`OWNER` and `DRIVER` to absolute paths. For each of 1, 4 and 8 lanes,
run control, candidate, candidate, control, saving each report separately.

```sh
TMPDIR=/data "$DRIVER" mixed "$OWNER" "$LANES"
```

Require a successful exit, a passing report, matching workload identity,
3,200 attempts, 3,200 exact acknowledgements, reconciled counters and
3,200 byte-verified objects after strict reopen. The client rejects a
successful reply observed before its own encoded request ends. This
checks the local sender. The recovery audit independently checks what
the owner stored.

### Check a saved pair

Use the latest driver in this change, which adds a read-only comparison
after the trial. Supply one JSON report per file, each at most 512 KiB.
Take the binary hashes from the build manifest for the two owner
executables and identify the pair in your run log.

```sh
"$DRIVER" cache-device-cost control.json "$CONTROL_SHA256" \
  candidate.json "$CANDIDATE_SHA256" four-lanes-first-pair
```

Use distinct expected owner hashes. The tool reconciles the workload,
acknowledgements, reopen evidence, timing, block counters and available
owner counters. The pair label is caller supplied. Preserve the original
manifests, guest device configuration, report hashes and exit status
separately. Arithmetic checks cannot establish which disks backed two
guests or when counters were captured.

## What happened on one host

Each run used Linux 7.3.9-0-virt and a fresh 768 MiB ext4 image mounted
with `noatime`. The workload alternated 1,600 calls of each method
in 128-object windows. Its 3,200 distinct 128 KiB objects total
400 MiB, with 7,805 unique chunks. The logical quota was 1 GiB.
The owner inventory listener was enabled on an ephemeral port in
both arms.

Throughput uses acknowledged calls divided by elapsed upload window
time. The p99 covers all calls. Guest block statistics include the
post-upload filesystem sync and exclude the restart audit. Subtract
the before array from the after array using zero-based elements 4
for writes completed and 9 for milliseconds busy. Bytes written and
flush completions are also reported directly. The final pair of
columns counts mixed attempts and participating streams. A dash
indicates that the control did not export these counters.

| Lanes | Pair | Owner | Calls/s | p99 ms | Writes | Bytes written | Flushes | Busy ms | Mixed | Streams |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | Control | 76.44 | 19.33 | 44120 | 636248064 | 9834 | 37919 | – | – |
| 1 | 1 | Mixed | 76.99 | 19.11 | 44124 | 636264448 | 9834 | 37939 | 0 | 0 |
| 1 | 2 | Mixed | 75.92 | 19.13 | 44121 | 636252160 | 9834 | 37561 | 0 | 0 |
| 1 | 2 | Control | 75.56 | 19.07 | 44123 | 636260352 | 9834 | 37999 | – | – |
| 4 | 1 | Control | 118.85 | 48.98 | 31552 | 577040384 | 6406 | 25202 | – | – |
| 4 | 1 | Mixed | 147.97 | 37.25 | 26530 | 551534592 | 4997 | 20058 | 800 | 1200 |
| 4 | 2 | Mixed | 162.81 | 35.4 | 26540 | 551522304 | 5000 | 18290 | 800 | 1200 |
| 4 | 2 | Control | 112.43 | 50.03 | 32548 | 581341184 | 6682 | 26405 | – | – |
| 8 | 1 | Control | 130.3 | 94.63 | 30004 | 569184256 | 5981 | 22967 | – | – |
| 8 | 1 | Mixed | 262.39 | 45.77 | 17809 | 509775872 | 2702 | 10929 | 800 | 1561 |
| 8 | 2 | Mixed | 261.71 | 45.16 | 17772 | 509628416 | 2685 | 10912 | 800 | 1569 |
| 8 | 2 | Control | 132.5 | 95.15 | 28913 | 564326400 | 5699 | 22282 | – | – |

All twelve runs passed the strict reopen audit. With one lane the
candidate dispatched no mixed attempts, and both binaries handled
about 76 calls per second. With eight lanes both candidate runs handled
about 262 calls per second against 130–132. Guest busy time dropped
from 22–23 seconds to about 11. At four lanes the benefit was smaller.
Queue depth and interleaving affect how many streams can share a commit.

Two pairs per load on one host are descriptive. The guest reports
device completions and busy time, which depend on merging, queueing,
the host and the backing store. These counts cannot establish physical
media IOPS, billing, cluster throughput, crash survival under power
loss or whole-build latency. Repeat with realistic duplicate rates,
retention and independent machines before sizing a deployment.
