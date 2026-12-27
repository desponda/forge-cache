# Device I/O during the disposable-owner Bazel trial

The optional capture measures guest block-device activity around each of the
12 Bazel invocations in the [disposable-owner trial](../test/guest/disposable-owner/README.md).
It uses the same workload, device loss, replacement, and strict reopen checks.
Run it on the five filesystems in that guide with the external supervisor
already arranged. Set `FORGE_BUILD_IO=1` for the runner. Leave it unset for
the original run without capture.

From the repository root, with the absolute paths from the trial guide:

```sh
FORGE_BUILD_IO=1 timeout --signal=TERM --kill-after=25s 750s \
  ./test/guest/disposable-owner/run.sh --disposable \
  "$forge" "$bazel" "$etcd" "$etcdctl" \
  "$stable" "$owner1" "$owner2" "$owner3" "$spare"
```

The runner prints its evidence directory under `STABLE`. Keep the process exit
status, the supervisor's volume withdrawal record, and the evidence directory.
For a successful run, use the following command from the repository root
with the matching source and locally cached Rust dependencies:

```sh
cargo run --manifest-path native/service/Cargo.toml --locked --offline \
  --example build-io -- /absolute/path/to/evidence/build-io.tsv
```

The example reads the saved capture and emits JSON. Both the runner's
successful exit and a complete capture are required. Keep partial captures
for diagnosis. The decoder rejects incomplete evidence.

## What is sampled

Each phase has a before and an after snapshot around its Bazel invocation.
The rows refer to pinned guest block-device IDs. A slot identifies a
volume throughout the drill, even when a different volume takes over
an owner's serving address.

| Slot | Volume |
| --- | --- |
| 0 | Stable evidence, Bazel state, voter stores, and router and coordinator scratch. Interpret this shared device separately. |
| 1 | Original owner 1. |
| 2 | Original owner 2, the volume withdrawn during the drill. |
| 3 | Original owner 3. |
| 4 | Spare, later used by the replacement serving at owner 2's address. |

| Slots sampled | Bazel phases in capture order |
| --- | --- |
| 0, 1, 2, 3, 4 | `warmup`, `warm-hit` |
| 0, 1, 3, 4 | `published`, `outage-hit`, `during`, `during-hit`, `spare-warm`, `spare-fresh`, `spare-during`, `cold-hit`, `cold-during`, `cold-large` |

After loss, the capture skips slot 2 entirely. Its absence in later phases
represents a withdrawn volume. Slots 1 and 3 remain measurable while their
owner processes are stopped.

Despite the filename, `build-io.tsv` is ASCII with single spaces, LF line
endings, and no header. Each sample has the phase, `before` or `after`, slot,
pinned device `major:minor`, uptime in seconds with two decimal places,
and all 17 unsigned counters from that device's
`/sys/dev/block/MAJOR:MINOR/stat` row. Preserve the file as emitted.
There are 100 sample rows, then the exact terminal line:

```text
FORGE_DISPOSABLE_OWNER_PASS generation=2 builds=12 hits=9 repairs=0
```

## How to interpret a run

1. Use `phases[].owners` and `phases[].stable` to compare the same build
   phase across matched runs. The top-level `owners` and `stable` sum
   those build windows. Compare completed reads, writes, bytes and
   flushes separately. Data operations count completed reads and writes.
   Linux block sectors count as 512 bytes.
2. Read the matching `observed.owners` or `observed.stable` for each
   device's activity from its first before sample to its last after
   sample. The matching `between` fields sum the intervals from one
   build's after sample to the next build's before sample on that device.
   For raw counters and `device_ms`, the build-window sum plus
   `between` equals `observed`. Each `slots[]` entry provides the same
   breakdown for one device. Time before the first sample and after the
   last sample remains outside the report, including any later activity
   on withdrawn slot 2.
3. Use `data_ops_per_build` for operations normalized by observed builds.
   Role totals use 12 builds. Per-slot figures use that slot's `builds`
   count, which is two for slot 2. Between-build operations per build
   express work over the trial cohort. They do not assign that work to
   individual builds.

For a group, `device_ms` sums each device's sampled elapsed time. Dividing
`busy_ms` or `weighted_ms` by that sum yields a device-time-weighted busy
fraction or mean in flight. In the [economics CLI](DEVICE_IO.md), the
aggregate mean in flight divides summed weighted time by the common
wall-clock interval, giving the combined mean in flight across devices
for a matched window. Keep these denominators explicit when comparing
reports. A ratio with zero elapsed time as its denominator is null.
Adjacent snapshots can share an uptime tick even when their counters changed.

Keep the same workload, concurrency, volume coverage and storage layer
across comparisons. Label the stable disk as shared and keep it separate
from the owner totals. Recovery, filesystem work and delayed writeback
can contribute inside and between builds. Device counters describe
activity at the sampled guest block layer. They leave cache-only
attribution, peak IOPS, queue and latency percentiles, physical media
writes and durability unresolved. Use [cache cost accounting](CACHE_COST.md)
for actual spend and successful build counts in a matching scope. The
capture supplies no provider billing figures.

## Three trials with a lost owner

All 36 builds succeeded. Each trial recorded nine verified remote hits,
three publications, one filesystem withdrawal, rebuild under a new identity,
a cold service restart and zero final repair debt. The total over all three
trials was 1,290 completed owner writes. Looking only inside the 36 build
commands would have missed 502 of them (38.9%). This is a reason to keep
the between-build intervals when deciding how much load a node can serve.

Use the commands above and the workload and service from
`143545864f4b8bf8c016983d27d9dcfc2bccacdb` with the current offline
decoder. The service binary used Rust 1.101.0, locked release settings and
`aarch64-unknown-linux-musl`. Its SHA-256 was
`18f91ab22073c7f610c89c7e58a87ffaab6149fa424762db40e4badfb627fb4f`.
Each run started in a fresh arm64 Linux 7.3.9-0-virt guest with Bazel
7.6.1, three etcd 3.7.5 voters and five virtual ext4 devices. The stable
volume was 4 GiB. Each owner and spare volume was 512 MiB. All mounts
used noatime with inode table and journal initialization completed up front.

### Owner devices

There were no completed block reads in these sampled intervals. The
guest can serve data from page cache, including after a service restart.
Here operations per build happen to equal writes per build. Flushes are
reported separately. The write time is cumulative write milliseconds
divided by writes. Mean in flight is weighted milliseconds divided by
device milliseconds.

| Run | Writes in builds | Between | Observed | Ops/build | Flushes | Bytes written | Mean write ms | Mean in flight |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 260 | 169 | 429 | 35.75 | 173 | 11132928 | 2.31 | 0.0142 |
| 2 | 268 | 164 | 432 | 36.00 | 175 | 11149312 | 2.51 | 0.0151 |
| 3 | 260 | 169 | 429 | 35.75 | 173 | 11132928 | 2.39 | 0.0146 |

The original owner in slot 2 contributed 39 writes in each run before
its withdrawal. The spare recorded 153, 154 and 153 writes over its
sampled life. Compare a change to rebuild batching against the same
coverage and verification checks. Keep owner-specific totals even when
one in-flight repair overlaps a foreground upload.

### Shared stable device

| Run | Writes in builds | Between | Observed | Flushes | Bytes written | Mean in flight |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2101 | 336 | 2437 | 1448 | 206831616 | 0.2769 |
| 2 | 2134 | 331 | 2465 | 1470 | 207044608 | 0.2685 |
| 3 | 2084 | 344 | 2428 | 1459 | 206860288 | 0.2934 |

The stable disk also recorded zero completed block reads. It carried
Bazel state, the report and the three voters together. These totals
cannot isolate metadata overhead. A cost comparison needs dedicated
devices for coordination, multiple hosts, identical offered load, and
a workload large enough to force cache misses and turnover.

### A busy-time anomaly

In run 1, slot 3 gained 5,892 busy milliseconds in the 3,620 ms gap
before `cold-hit`. The same gap added only 55 weighted milliseconds.
The source of this discrepancy is unresolved. The full slot average
would hide it. Each `busy_overruns` count identifies how many positive
duration intervals had more busy milliseconds than elapsed milliseconds
before aggregation. It stays one in the affected slot and owner span
and zero in both later runs. A zero-duration gap has no usable rate.
Keep the original counters and ratios. Do not interpret that busy-time
sample as utilization or infer a queue from it.

For sizing, compare operations per successful build under the same load,
then check time in flight, upload wait, refusals, and end-to-end p95 and
p99 together. The [mixed owner experiment](READ_CONTENTION.md) records
a separate source of read delay while device work stays comparable.
