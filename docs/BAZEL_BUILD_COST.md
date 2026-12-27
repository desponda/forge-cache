# Disk work per verified Bazel build

A second or third copy has a cost even when every reader gets a hit.
Use this trial to count completed writes, bytes, flushes and time spent
busy on the cache device. It also checks the outputs and counts actual
Bazel executions. For the cost of the owners alone, see the
[replica trial](REPLICA_COST.md).

## What the trial measures

The one-copy profile uses a disposable router and one standard owner.
A lost owner can cause misses. The three-copy profile uses a local
cluster router and three standard owners with all three acknowledgements
required. Each arm keeps the action authority and **all** its stores on
the same dedicated disk. This charges the entire cache to one meter. The
three stores share a failure domain and compete for that disk. Differences
include the two routers' protocols and metadata work. Use separate trials
to measure independent hosts, placement traffic or recovery.

Each fresh guest runs the same [64-artifact workload](../native/service/examples/bazel-evidence/COST.md).
A control build runs without a cache. A cold build publishes 16 MiB.
Warm reads reuse all 64 actions. A 4 KiB edit to each of 16 inputs results
in 48 hits and 4 MiB of new outputs. The last build follows a clean stop
and strict reopen of the same stores. It must reuse all 64 edited or
unchanged results. Each build starts with a fresh output base and
downloads all outputs. The verifier checks every action, digest and
artifact against the fixture. Pin, roster and store file identities must
survive restart. The trial fails on an upload warning or incomplete build.

## Reproduce the comparison

Build once on Linux with the locked dependencies available. Keep the
same binaries across trials. Use the standalone Linux Bazel 7.6.1 binary.

```sh
cargo build --locked --offline --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example bazel-evidence --example disk-deltas --example build-pair
```

Run four isolated Linux guests in `one three three one` order, one at
a time. Give each guest only loopback networking. Use a fresh **whole**
virtio disk for cache data and a separate whole virtio disk for Bazel
and logs. The reference used ext4 with `noatime` and eager filesystem
initialization, 512 MiB on `vdb` for cache data and 4 GiB on `vda` for
scratch. Keep swap, service logs, system activity, the executable files
and unrelated writers off the cache disk. Device counters include
anything else using it. The runner rejects a partition, a shared disk,
an extra mount of the measured filesystem or an unverified backing device.
It never formats a device.

Start from the repository root as an unprivileged user with write
access to both dedicated mount points. Set `ARM`, `BAZEL`,
`SCRATCH_MOUNT` and `CACHE_MOUNT` for the current guest. Use a private
directory on each. Keep the cache and scratch directories empty before
starting. Use a different output path for each trial.

```bash
set -euo pipefail
umask 077
bin=$PWD/native/service/target/release
mkdir -m 700 "$SCRATCH_MOUNT/run" "$CACHE_MOUNT/data"
FORGE_COST_DISK_STAT=/sys/class/block/vdb/stat \
  bash test/disposable-cache/build-cost.sh \
    "$bin/forge-service" "$bin/examples/bazel-evidence" "$BAZEL" \
    "$SCRATCH_MOUNT/run" "$CACHE_MOUNT/data" "$ARM" >"$SCRATCH_MOUNT/result.jsonl"
```

Preserve the command's exit status, executable checksums, raw `*.stat`
snapshots, reports, logs and final JSONL from each guest. A failed or
interrupted run is evidence of a failure. Never include its completed
prefix as a passing sample. Without `FORGE_COST_DISK_STAT` a functional
run emits `null` disk records and cannot enter a device comparison.

Collect the four original JSONL files in execution order. The comparator
requires all five verified phases and a final success in every file.
Version 2 binds every row to the guest boot ID and the ordered executable
digests for the service, evidence reader, Bazel and disk meter. The
runner checks those files before and after each run. Require one boot
ID per file, four distinct boots and one toolset across the four files.
The comparator rejects legacy rows, missing fields, duplicate active
samples, spliced phases from different boots and mismatched outputs.
These are consistency checks on reported observations. An operator still
has to isolate the devices, keep the original files and verify guest
provenance.

```sh
native/service/target/release/examples/build-pair \
  01-one.jsonl 02-three.jsonl 03-three.jsonl 04-one.jsonl
```

Each output phase sums two completed builds per profile. The control is
checked and excluded from the sums. The `disk-deltas --builds BEFORE
AFTER VERIFIED_BUILDS` command can also report exact per-build fractions
from a single device window. Use samples from the same device and boot.
Both ends require zero I/O in flight. A counter regression fails the
calculation. Keep optional metrics unavailable when the kernel omits them.

## Earlier four-guest trial

These measurements predate version 2. Keep the original observations
separate from new comparisons. Repeating the trial needs four fresh
receipts with the required boot and executable fields.

The runner and counter reader were from `f5ba92fa`. The release service
and Bazel verifier were built from `50ca62b6` with identical production
and verifier sources. The four runs below used one physical host. Every
build passed. Durations use the guest monotonic clock at 10 ms resolution.
Filesystem syncs bracket the device window and sit outside the build timer.
Service startup, shutdown and post-build verification are outside both.

| Run | Copies | Phase | Build ms | Writes | Bytes written | Flushes | Busy ms | Weighted ms |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | Cold | 3,210 | 1,681 | 25,763,840 | 431 | 1,513 | 3,297 |
| 1 | 1 | Edit | 2,020 | 453 | 4,096,000 | 117 | 428 | 863 |
| 2 | 3 | Cold | 6,260 | 5,690 | 80,113,664 | 1,273 | 4,507 | 11,615 |
| 2 | 3 | Edit | 2,510 | 1,204 | 11,218,944 | 269 | 927 | 2,395 |
| 3 | 3 | Cold | 6,320 | 5,681 | 80,502,784 | 1,252 | 4,602 | 11,800 |
| 3 | 3 | Edit | 2,470 | 1,153 | 11,333,632 | 264 | 903 | 2,276 |
| 4 | 1 | Cold | 3,260 | 1,720 | 25,944,064 | 434 | 1,606 | 3,387 |
| 4 | 1 | Edit | 2,030 | 454 | 4,100,096 | 114 | 422 | 877 |

Averaged over one cold and one edited build, the one-copy path used
2,154 completed writes and 1,984.5 busy ms in total. The three-copy
path used 6,864 writes and 5,469.5 busy ms. Both arms recorded **zero
write bytes** in every control, warm and reopened build window. Each of
those windows still recorded one completed write and one flush. The
uncached control suggests a cost from the measurement boundary. Report
both counters as observed, without subtracting them or adding them together.

Warm builds took 1,650 and 1,660 ms with one copy and 1,630 ms both times
with three. Reopened builds took 1,660 and 1,640 ms with one copy and
1,590 and 1,630 ms with three. The guest reported zero device reads for
every build. The OS page cache survived the process restart. These windows
cannot establish cold-disk read cost, peak IOPS, SSD wear or cloud billing.
Weighted milliseconds accumulate outstanding I/O time and can exceed wall
time. To estimate cost per successful production build, repeat with the
actual storage class, request mix, turnover and failures, including the
cost of rebuilding misses.
