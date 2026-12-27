# Public read bursts on one-copy caches

A short burst should use a free slot when an earlier response drains.
A slow reader must not occupy a second payload buffer while it waits.
The [admission decision](decisions/0047-public-read-admission.md)
describes the limits. This comparison covers the standard
`disposable-router`. Standard `disposable-edge` and `disposable-live-edge`
use the same limits. See the [paired trial](DISPOSABLE_RAM.md) for a
separate check of both dispatch paths.
The performance of independent action shards is outside this comparison.

## Reproduce

Use an unprivileged Linux account, free IPv4 loopback ports, a writable
local scratch volume and a complete checkout with the baseline commit.
Use one Rust toolchain and target for both binaries. Build the release
driver once. The following commands start in the repository root.

```sh
set -eu
umask 077
work=$(mktemp -d "$HOME/forge-pressure.XXXXXXXX")
git archive 96d8fb56fe7bcafa4e46533b6bece579f34475d1 | tar -x -C "$work"
cargo build --locked --release --manifest-path "$work/native/service/Cargo.toml" \
  --target-dir "$work/before" --bin forge-service
cargo build --locked --release --manifest-path native/service/Cargo.toml \
  --target-dir "$work/after" --bin forge-service --example router-hot
bash test/disposable-cache/read-pressure.sh \
  "$work/before/release/forge-service" "$work/after/release/forge-service" \
  "$work/after/release/examples/router-hot" "$work"
```

The [runner](../test/disposable-cache/read-pressure.sh) starts a
one-owner cache for each version with RAM admission disabled on both.
In `cells.jsonl`, the driver's `off` label means baseline and `on`
means candidate. It reverses the pair order on the second pass. Each
arm receives the same synthetic corpus of eight 128 KiB blobs. Each
lane makes 128 calls per cell with no retry. A full read returns one
blob, a range returns 4 KiB and a batch returns four blobs. The driver
warms each arm before measuring. This is a 1 MiB working set with warm
filesystem caches. It does not measure cold disks or network latency
between machines.

Keep the launch configuration, binary hashes, client status and all 24
cells from each invocation. Require successful shutdown, zero integrity
failures, `valid_measurement=true` and exact call accounting. Count
every refusal even when the driver exits successfully. A row with
`complete=false` did not serve the full offered workload.

## Results

Four fresh Linux arm64 guests on one host ran two pairs each against
a new ext4 disk. The same optimized service binaries and driver ran
in all four. The candidate was built from `370d22f9`. After b1 only
the harness changed to stop child processes in dependency order.
[Per-cell evidence](../test/disposable-cache/read-pressure.csv)
preserves the observed durations, verified bytes, calls, refusals and
latencies. Times are in nanoseconds. Rows b1 through b4 give the
following aggregates. Goodput divides total verified bytes by total
wall time. p99 is the mean of the eight per-cell p99 values of successful
calls. It excludes refusals and is not a pooled percentile.

| Clients | Read | Baseline MiB/s | Queued MiB/s | Baseline p99 ms | Queued p99 ms | Baseline refused | Queued refused | Calls per version |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 4 | Full | 607 | 625 | 1.43 | 1.29 | 0 | 0 | 4,096 |
| 4 | Range | 26 | 27 | 0.94 | 0.90 | 0 | 0 | 4,096 |
| 4 | Batch | 940 | 930 | 3.49 | 3.39 | 0 | 0 | 4,096 |
| 16 | Full | 640 | 705 | 3.07 | 3.84 | 12,564 | 0 | 16,384 |
| 16 | Range | 24 | 28 | 2.59 | 2.89 | 13,261 | 1 | 16,384 |
| 16 | Batch | 790 | 977 | 5.54 | 10.36 | 14,705 | 0 | 16,384 |

At four clients both versions served every request. Batch goodput
declined by about 1%. At sixteen clients the baseline turned away
40,530 calls. One queued range read was refused in b1. No integrity
failures occurred. Successful batch calls took longer in the tail
while more of them completed. These closed-loop clients progress to
the next request immediately after a refusal. They do not simulate
build retries or a fixed request arrival rate.

Trial a1 records a superseded shared unary queue (`cb9ef0eb`). It
still refused 3,721 of 15,360 calls, including 3,719 batch calls. A
separate deterministic test showed that a full read backlog could also
deny a write on every handoff. The final split protects other unary
operations. Exercise mixed builds with slow readers, pressure above
16 clients and separate hosts before sizing a deployment.
