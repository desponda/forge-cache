# Measure write amplification

Divide **device bytes written** by **acknowledged logical bytes** for one
specified interval. Report both numbers. For replicated writes, count the
input once and show each owner's device delta and the total separately.
Include router devices in the total if measuring the whole cluster.

Enter those totals as `device_written` and `logical_ingest` in a
[cache cost report](CACHE_COST.md). Record missing counters as unknown
if other devices in the chosen scope are unmeasured.

## A reproducible cold fill

Use an empty standard owner listening on port 19000 on an isolated Linux
device. Build outside the interval from the repository root with the locked
dependencies already cached.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example guest-load --example guest-usage \
  --example disk-deltas --example guest-cost
```

Set `device` to the whole device containing the store and `pid` to the
ready owner's process ID. Keep tools, logs and samples off that device.
Use the same boot, device and process throughout. The default release
directory below assumes no target directory override.

```sh
set -e
tools="$PWD/native/service/target/release/examples"
device=vda
samples=$(mktemp -d /dev/shm/forge-cost.XXXXXXXX)
cd "$samples"
"$tools/guest-usage" "$pid" > before.json
sync
cat "/sys/class/block/$device/stat" > before.stat
"$tools/guest-load" scale seed 19000 0 512 1 > seed.json
sync
cat "/sys/class/block/$device/stat" > after.stat
"$tools/disk-deltas" before.stat after.stat 67108864
"$tools/guest-usage" "$pid" > after.json
"$tools/guest-usage" before.json after.json
"$tools/guest-load" scale verify 19000 0 512 1 > verify.json
```

Require successful seed and exact readback of 512 distinct 128 KiB
objects. Preserve the reports and raw counter rows. One ARM64 Linux
guest run on an empty ext4 volume wrote 71,368,704 virtual device bytes
for 67,108,864 input bytes (1.0635×), with 128 completed flushes. That is
one cold populate on a single owner. Object sizes, concurrency, duplicates,
replication and durability settings all affect the ratio.

`disk-deltas` multiplies the change in Linux sectors by 512. Never add a
device and its partitions together. Other activity at that block layer can
enter the measurement. A virtual disk cannot establish physical media wear
or power-loss durability. Flushes count completed block requests and can
be `null` when unavailable. They do not count application sync calls.

## Separate the phases

- For verified reads, seed first and take a new pair of snapshots around
  `scale verify`. Pass zero logical bytes to `disk-deltas` and report raw
  read bytes, incidental writes and flushes. The write ratio is then null.
- For eviction, confirm replacements and specify how retries and duplicate
  writes count. Separate repair and growth where possible. Label overlapping
  work as mixed.
- For shutdown, snapshot after the workload, stop cleanly, sync and take
  another snapshot. This isolates the additional writeback interval.

`guest-usage` reports Linux process I/O, CPU ticks and memory samples.
The optional procfs fields `rchar` and `wchar` in other fixtures count bytes
passed through read and write operations. Neither process counters nor
file allocation measures device traffic.

For multiple guests use the [phase verifier](GUEST_SCALE.md#phase-cost-verifier).
Its denominator is the unique seed corpus even for reads or mixed traffic.
It checks saved reports and cannot establish when or where they were taken.
See the [streamed owner procedure](STREAMED_OWNER_COST.md) and the
[retention experiment](RETENTION_COST.md) for other workloads.
