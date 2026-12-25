# Fresh concurrent ByteStream uploads

Two sets of twelve balanced pairs showed the same pattern. Queued
uploads shared the cost of a durable commit at four and eight lanes.
Guest writes fell by about 13.3% and flushes by about 49%. With only
one upload in flight, writes were essentially unchanged.

## Repeat after queue corrections

The repeat compared `2feec8e4` with `53fe43bd` after the fallback,
cancellation and input lifetime fixes. The workload and offline reader
both came from `53fe43bd`. All 24 arms used a new 768 MiB ext4 volume
and one ARM64 Linux guest at a time with four vCPUs and 3 GiB of memory.
Use the same commands, corpus, four rounds, lane order and alternating
owner order below with the following staged binaries.

| Binary | SHA-256 |
| --- | --- |
| Baseline owner | `b383b085b4415ed4e5656e4c3a2b966d05f88ffdb9858c77e9904cc61aa11665` |
| Candidate owner | `9ca0d876fbda5dccaac57fe56709a7a4ae142440e50356fa730a8829d823dac3` |
| Workload and offline reader | `fd8ca70d0470026a6d3f778e01da97749bd9478171c8187a30948c04dd1c64fe` |

Every arm acknowledged 3,200 uploads. All 76,800 strict readbacks matched
and all twelve pairs passed `audit-fresh`. The owner was stopped after
the filesystem sync. This does not test power loss before that barrier.

| Lanes | Uploads/s | p50 (ms) | p99 (ms) | Guest writes (MiB) | Guest flushes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 76.3 → 75.8 | 12.92 → 12.97 | 19.58 → 19.34 | 606.77 → 606.78 | 9,834 → 9,834 |
| 4 | 79.3 → 151.6 | 49.77 → 25.95 | 64.69 → 37.23 | 606.89 → 526.25 | 9,843.5 → 5,010 |
| 8 | 79.7 → 150.4 | 99.44 → 52.28 | 122.60 → 68.40 | 606.78 → 525.92 | 9,848 → 5,003.5 |

The table above shows separate arm medians. The next table computes
candidate / baseline − 1 inside each pair before taking the median.

| Lanes | Uploads/s by round | Median uploads/s change | Median p99 change | Median guest write change | Median flush change |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | −3.3%, +2.7%, −0.5%, +1.0% | +0.3% | −1.2% | +0.001% | 0.0% |
| 4 | +87.0%, +93.7%, +88.7%, +94.8% | +91.2% | −42.0% | −13.3% | −49.1% |
| 8 | +84.3%, +91.7%, +84.5%, +92.5% | +88.1% | −44.2% | −13.3% | −49.2% |

At one lane the four guest write deltas were 0, +8,192, 0 and
+12,288 bytes. Two pairs lost throughput and one p99 rose by 3.7%.
Median paired owner CPU ticks changed by +2.8%, −21.9% and −19.3%
at one, four and eight lanes. These trials isolate a standard owner.
They leave retention, mixed traffic, separate hosts and the cost of a
client waiting for each durable singleton write as separate questions.

## Workload and evidence

`owner-stream-fresh-v1` sends 3,200 unique 128 KiB objects (400 MiB)
through ByteStream to an empty standard owner on IPv4 loopback. Each
lane uses its own connection with one in-flight upload. Each of 25
windows prepares 128 objects (16 MiB) outside its upload timer, then
drains before the next window. The upload phase has a 600-second
deadline. The corpus has 7,805 distinct CDC chunks,
a 23,557 / 62,453 / 8,197 byte framing pattern (truncated at the end of
each object), and a 1 GiB owner byte limit. Its ordered digest is
`5d663ab28e05e3aa65ac404c2a1be96572fd133367c52b7f73a1def78504ffd3`.
The sequential aged batch replay uses a separate workload.

All 24 arms ran serially on one physical host, each in a fresh ARM64
Linux `7.3.9-0-virt` guest with a clean 768 MiB ext4 image mounted
`noatime`. Arms were paired by lane count. Rounds 1 and 3 ran baseline
first and rounds 2 and 4 ran candidate first. Lane order within each
round was 4/1/8, 8/1/4, 1/8/4 and 4/8/1, respectively.

Each arm acknowledged exactly 3,200 uploads with no errors or skipped
objects. The driver reported a post-upload filesystem sync, owner
process kill and strict reopen of the same store. It read and checked
all 3,200 objects byte-for-byte and by digest after reopen. The offline
audit matched all twelve pairs and bound the two exact receipts per
pair. Total strict readbacks were **76,800** across 24 arms.

## Original results

Each cell shows the median across four arms as baseline → candidate.
Calls/s divides acknowledged calls by summed upload-window time.
Latency shows the median of the four per-arm percentiles.

| Lanes | Acknowledged calls/s | p50 (ms) | p99 (ms) | Guest writes (MiB) | Guest flushes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 75.0 → 79.3 | 13.0 → 12.4 | 19.7 → 19.1 | 606.78 → 606.78 | 9,834 → 9,834 |
| 4 | 79.2 → 154.7 | 49.8 → 25.1 | 65.0 → 36.2 | 606.88 → 526.13 | 9,843.5 → 5,008.5 |
| 8 | 80.8 → 151.1 | 98.0 → 51.6 | 118.6 → 67.8 | 606.77 → 525.91 | 9,847.5 → 5,007 |

Pair changes are candidate relative to baseline. The rows show the
observed range for each lane count. At one lane, paired write deltas
were 0, −12,288, 0 and +12,288 bytes, with identical flush counts.

| Round | Lanes | Calls/s | p50 | p99 | Guest writes | Guest flushes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | +4.6% | −2.0% | −3.1% | 0.00% | 0.0% |
| 2 | 1 | +10.8% | −6.4% | −2.9% | −0.002% | 0.0% |
| 3 | 1 | +4.2% | −3.4% | −4.4% | 0.00% | 0.0% |
| 4 | 1 | −1.0% | +0.5% | −0.6% | +0.002% | 0.0% |
| 1 | 4 | +86.5% | −46.9% | −42.6% | −13.29% | −49.1% |
| 2 | 4 | +95.3% | −49.0% | −46.6% | −13.32% | −49.2% |
| 3 | 4 | +95.2% | −50.2% | −43.0% | −13.32% | −49.2% |
| 4 | 4 | +95.3% | −49.7% | −43.3% | −13.25% | −49.0% |
| 1 | 8 | +89.9% | −47.5% | −44.9% | −13.34% | −49.1% |
| 2 | 8 | +89.8% | −48.3% | −42.7% | −13.33% | −49.2% |
| 3 | 8 | +84.5% | −46.3% | −41.2% | −13.30% | −49.1% |
| 4 | 8 | +82.7% | −46.1% | −39.6% | −13.33% | −49.2% |

Throughput changes ranged from −1.0% to +10.8% at one lane,
+86.5% to +95.3% at four, and +82.7% to +89.9% at eight.
The full upload phase, including preparation gaps, had median paired
elapsed changes of −4.3%, −48.5% and −46.0%, respectively.
Median paired changes in owner user plus system ticks over that phase
were −9.5%, −35.2% and −19.8%. These are whole-process counters.

## Resource bounds

On the default standard owner, four shared ByteStream transfer permits
cap accepted queued upload inputs at four × 3 MiB, or 12 MiB. An
eligible fresh group borrows two to four of those inputs, up to 3 MiB
total. Fresh preflight adds at most 196 borrowed chunk records and
uses no extra payload copy.
Independent admission can use up to 3 MiB to verify one stored duplicate
or up to 256 KiB to verify a reused chunk.

The writer releases a completed input before publishing its reply.
Including one duplicate verification buffer, the logical queued-stream
payload bound is 15 MiB.
After handoff to a storage worker, disconnects can skip unstarted jobs
but do not interrupt blocking storage work or release its permits early.
The 12 MiB overlaps the four × 16 MiB budget for standard upload
vectors. The queued-stream bound excludes other uploads, read and
transport buffers, allocator capacity, index memory and page cache.
Process RSS requires a separate measurement.

## Reproduce and audit

Use release executables for ARM64 Linux. Build the service at each owner
revision, and build `streamed-owner-cost` at each tool revision. Use
one build job and the locked dependencies. From each corresponding
checkout, use the applicable command.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --target aarch64-unknown-linux-musl --manifest-path native/service/Cargo.toml \
  --bin forge-service
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --target aarch64-unknown-linux-musl --manifest-path native/service/Cargo.toml \
  --example streamed-owner-cost
```

Use these versions for the original trial. For the corrected repeat,
substitute the revisions and hashes at the top of this page, including
the two owner hashes passed to the audit command.

| Staged artifact | Source | Staged SHA-256 |
| --- | --- | --- |
| Baseline owner (`base`) | `c662be6f` | `362ff74b1461480c232c555ec7c375109198370b72bfe81a0e0672fbbf898d18` |
| Candidate owner (`cand`) | `6030fa70` | `4ae907352749a461aea370753091aa57a7ea703a44a7addf807d5ed0865ce516` |
| Fresh workload (`streamed-owner-cost`) | `c7aed0e8` | `5215a1d813aa5dd04e21d3ad7a4a5f6ff66b09b437f0d96fc3b48cf1f85d923a` |
| Offline audit (`streamed-owner-cost`) | `e14a7ae9` | `cf0025ae2056dcc4713108d5154599930aa7cb4fd5bd20755ad5490525f7630f` |

Stage the two owners and the workload in the guest's read-only
`/host`. Give each arm a fresh disposable ext4 guest volume mounted
at `/data`, with no competing writes. Set `pair` to the round number,
`lanes` to 1, 4 or 8 and `arm` to `base` or `cand` before running this
inside the guest. Capture serial output outside the measured volume.

```sh
set -eu
cd /data
printf 'BEFORE %s %s %s\n' "$pair" "$lanes" "$arm"
sync
TMPDIR=/data /host/streamed-owner-cost fresh "/host/$arm" "$lanes"
printf 'AFTER %s %s %s\n' "$pair" "$lanes" "$arm"
sync
```

Require matching BEFORE and AFTER markers, a zero guest exit and
one raw JSON receipt per arm. Save those lines with a final newline
as `p1-1-base.json`, `p1-1-cand.json` and so on. In a separate audit
environment, put the audit executable and all receipts in one directory
and run the following from that directory. For rebuilt owner binaries,
use the SHA-256 values of the binaries staged for that run.

```sh
set -eu
base_sha=362ff74b1461480c232c555ec7c375109198370b72bfe81a0e0672fbbf898d18
cand_sha=4ae907352749a461aea370753091aa57a7ea703a44a7addf807d5ed0865ce516
for pair in 1 2 3 4; do
  for lanes in 1 4 8; do
    id="p$pair-$lanes"
    ./streamed-owner-cost audit-fresh "$id-base.json" "$base_sha" \
      "$id-cand.json" "$cand_sha" 7.3.9-0-virt
  done
done
```

The audit validates per-object outcomes, reported strict readback,
corpus and executable identity, latency percentiles, and deltas from
raw block counters. See the
[fresh driver contract](STREAM_DUPLICATES.md#fresh-400-mib-upload-companion)
for measurement boundaries. Guest device counters span the sample after
initial sync through the post-upload sync, before owner stop and readback.
They include ext4 activity on the measured guest device. Physical
media traffic, crash before sync, aged workloads, and concurrent traffic
across hosts are outside this trial.

The measured candidate predates the two fallback changes at `12ea1f8e`
that release callers at each singleton commit and drain pending jobs
after a failed election. These figures apply to `6030fa70`.
