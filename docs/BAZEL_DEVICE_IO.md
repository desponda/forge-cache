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
