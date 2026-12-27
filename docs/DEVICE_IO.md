# Measure cache device I/O

Use the offline `forge-service economics` report to compare completed block
operations per successful build and spot contention during cache traffic.
Collect build outcomes, RPC latency and [actual spend](CACHE_COST.md)
separately. Device operations describe observed work in the sampled window.

## Capture a matched window on Linux

1. Choose a fixed set of whole block devices in the measurement scope. Count
   one non-overlapping layer of the storage stack. For device-mapper or RAID,
   sample either the mapped devices or the underlying devices. Combining layers
   can count the same I/O twice. Include router, voter and owner devices if
   claiming whole-cluster coverage. Keep the slot-to-device roster private.
2. Use the same boot, devices and accounting layer for both samples of a
   window. Run a matched build workload with the same concurrency, durability
   policy and warmup state in each comparison arm. Keep tools and logs off the
   measured devices. Prefer isolated devices. On shared devices the counters
   include unrelated traffic, so label the scope as shared and leave cache-only
   attribution unknown.
3. For each device, read its whole-device `stat` row immediately before and
   after the workload. Sample all devices as close to the common boundaries as
   possible. Record integer Unix start and end seconds around the same workload
   and include every successful build, failure and retry in the window. If
   background repair or writeback is part of the measurement, keep it within
   both arms' window policy. Use the same drain policy in both arms.

For one device, set `device` to its local whole-device name and run in a
private directory on an unmeasured filesystem. This shell function emits a
JSON array from one kernel row. Repeat with distinct slots for more devices.

```sh
umask 077
snapshot() {
    awk '
        NR != 1 || NF != 17 { exit 1 }
        {
            for (i = 1; i <= NF; i++)
                if ($i !~ /^(0|[1-9][0-9]*)$/) exit 1
            for (i = 1; i <= NF; i++)
                printf "%s%s", (i == 1 ? "[" : ","), $i
            print "]"
        }
        END { if (NR != 1) exit 1 }
    ' "/sys/block/${device:?set a whole-device name}/stat"
}

snapshot > before.json && date +%s > start.seconds
# Run the workload and record its outcomes.
date +%s > end.seconds && snapshot > after.json
```

Use both successful captures as the `before` and `after` arrays in one report
input. Abort the measurement if either capture failed or if a device was
replaced or reset. Keep the original 17 fields in Linux order, including
merged operations, in-flight I/O, discards and flushes. Slot numbers are unique
integers from 0 through 23, with one to 24 rows. The input remains limited to
16 KiB. The parser rejects malformed rows, unknown fields, decreasing
cumulative counters and overflow. The in-flight field, ninth in the row, is
a gauge and may decrease. Omit `device_io` or set it to `null` when unavailable.
If supplied, `bytes.device_written` must equal the sum of the measured device
write bytes over the same scope.

## Worked example

Save this synthetic window as `device-window.json` and run
`forge-service economics device-window.json --json` with `FORGE_*` settings
unset. The command reads saved input offline. Text and HTML also show the
Device I/O section.

```json
{
  "schema": "forge-economics-input-v1",
  "window": {"start_unix_seconds": 1200, "end_unix_seconds": 1210},
  "scope": {
    "corpus_id": "builds-example",
    "client_profile": "bazel-7.6.1-jobs-4",
    "acknowledgements": 2
  },
  "currency": "USD",
  "successful_builds": 4,
  "failed_attempts": 1,
  "bytes": {"device_written": 81920},
  "device_io": [
    {
      "slot": 0,
      "before": [100,3,2000,300,60,2,1000,500,2,800,1300,4,0,80,6,10,15],
      "after": [140,6,2320,1100,80,5,1160,1700,1,2600,3700,5,0,96,7,14,23]
    }
  ]
}
```

Slot 0 completed 40 reads, 20 writes and 4 flushes in 10 seconds.
Linux sectors are 512 bytes for these counters, so 320 sectors read and
160 sectors written give 163,840 read bytes and 81,920 write bytes.
The report places observations in `device_io.devices` in slot order and
sums the deltas in `device_io.total`. Totals omit `slot` and `busy_fraction`.
JSON ratios have exact `numerator` and `denominator` fields, or `null` for a
zero denominator.

| Measure | Calculation | Result |
| --- | ---: | ---: |
| Data IOPS | (40 + 20) / 10 s | 6 |
| Read / write IOPS | 40 / 10 s, 20 / 10 s | 4 / 2 |
| Reads / writes / flushes per success | 40 / 4, 20 / 4, 4 / 4 | 10 / 5 / 1 |
| Read / write await | 800 ms / 40, 1,200 ms / 20 | 20 ms / 60 ms |
| Mean in flight | 2,400 weighted ms / 10,000 ms | 0.24 |
| Busy fraction for slot 0 | 1,800 busy ms / 10,000 ms | 0.18 |

## Compare contention and cost

Start with actual spend per successful build from [matched economics
reports](CACHE_COST.md#read-paired-hit-coverage-alongside-cost). Keep failed
attempts and retries in the cost and I/O windows. Compare writes, bytes and
flushes per successful build alongside success rate and verified hit coverage.
Data IOPS counts completed reads and writes. Report flushes separately.
Guest operations cannot establish billed operations or physical media writes.

For a build that slows down during owner loss or recovery, run the
[disposable-owner capture](BAZEL_DEVICE_IO.md) and decode the saved receipt
with `build-io`. Keep the raw capture and runner exit status. A complete
report covers 12 builds and 50 positive-duration device windows. Compare
the same phase and slots across runs. Read `phases[].owners` for owner I/O
and `phases[].stable` for the shared Bazel, voter, scratch and evidence disk.
Use each slot's `builds` count when comparing its per-build figures. Slot 2
has two observed builds before withdrawal. Its later activity is unobserved.
Use `observed.owners.data_ops_per_build` to include the work between builds.
Compare with `owners.data_ops_per_build` for the build windows alone.
Recovery and delayed writeback can contribute to both. The receipt cannot
identify the process behind each operation or establish spend.

## Find where latency accumulates

Repeat matched read-only, write-only and mixed windows on disposable storage.
Keep the offered request rate, concurrency, workload and drain policy fixed.
Record read and write RPC p99 separately, with all refusal and timeout counts.
Collect queue wait and service time using the [upload timing
counters](decisions/0004-rust-reapi.md#upload-queue-timing). Compare shorter
aligned windows around the slow periods to look for bursts. The build receipt
provides averages over each invocation. Mean read and write duration include
queueing and service. Mean in flight uses weighted time over sampled device
time and can exceed one. The build receipt reports a mean per sampled
device. The economics CLI uses the common wall-clock interval and reports
combined concurrency across devices. Busy fraction alone cannot establish
the device's capacity. When busy time exceeds the elapsed interval, text
and HTML show a warning. The raw ratio is preserved in JSON. Check
sampling boundaries and device identity. Compare the [observed counter
anomaly](BAZEL_DEVICE_IO.md#a-busy-time-anomaly) before sizing a node.

| What moves with p99 | What to check next |
| --- | --- |
| Owner write bytes or flushes per success rise, with higher write duration and mean in flight | Separate fresh writes, duplicates and recovery. Check writeback and sync windows on a dedicated owner device. Compare acknowledged work and exact reopen checks. |
| Several devices slow together, including the stable disk | Check concurrent guest and host load, CPU scheduling, and host storage telemetry. Repeat with other workloads idle and the same guest resources. |
| RPC p99 or refusals rise while device activity stays flat | Check upload queue wait versus service time, then inspect admission limits, the writer lock, verification CPU and router or voter delays. Compare the same offered load and check client scheduling delay. |

Use the [direct-owner cost driver](STREAMED_OWNER_COST.md) to isolate storage
phases and keep the raw process and device counters with each paired result.
Device averages cannot locate a software stall or give a latency percentile.
