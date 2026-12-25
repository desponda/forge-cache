# Measure write amplification

Measure a defined interval on an isolated Linux block device. The basic
ratio is **block-device bytes written ÷ stated logical workload bytes**.
Always report both numbers, the device and the interval. For replicated
traffic, say whether the numerator is one owner or the sum across owners;
keep the logical input denominator counted once. Do not use segment growth,
allocated file bytes, process writes, flush counts or a router counter as a
device-write numerator.

## Capture a block-device interval

From the repository root on Linux, build the measurement tools before the
window using the locked guest-scale command:

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example guest-load --example guest-summary \
  --example guest-usage --example disk-deltas --example guest-cost
```

`disk-deltas` accepts two saved rows from the same Linux
`/sys/class/block/DEVICE/stat` file and a decimal logical-byte denominator.
For the 512-object, 128 KiB guest-scale seed, the logical input is 67,108,864
bytes:

```sh
device=vda
disk_deltas=/path/to/disk-deltas
logical_bytes=67108864
sync
cat "/sys/class/block/$device/stat" > before.stat
guest-load scale seed 19000 0 512 1 > seed.json
sync
cat "/sys/class/block/$device/stat" > after.stat
"$disk_deltas" before.stat after.stat "$logical_bytes"
```

Start the services and finish readiness checks before the initial `sync`.
An empty store is a cold-populate workload, not proof that the device or host
cache is cold.

This uses the `guest-load scale seed PORT FIRST COUNT CLIENTS` command from
the [guest scale procedure](GUEST_SCALE.md). Run it with the same procedure's
isolated topology and record snapshots for each owner device as well as the
router device. `sync` before the first snapshot drains earlier work;
the final `sync` and snapshot include writeback caused by the workload.
Capture them on the same device and boot, keep the original rows and record
the phase boundaries. Use separate stores, receipts and intervals for each
trial. Do not combine a seed, a read pass and a shutdown in one interval.

The output is one JSON object with `read_bytes`, `write_bytes`, `flushes`,
`logical_bytes` and `write_amplification`. `write_bytes` is the increase in
the Linux block counter's sectors multiplied by 512. `flushes` is a count of
completed block flush requests, or `null` when that counter is unavailable;
it is not bytes, application fsync calls or a durability result. A zero
logical denominator produces `write_amplification: null`.

`/sys/class/block/DEVICE/stat` counts all traffic at that block layer, not
just Forge. Use the whole device consistently and do not add its partition
counters to it. A guest's `vda` is a virtual-device observation: it does not
identify writes to physical media. Shared host activity, filesystem and
kernel writeback can enter the interval. A device counter delta cannot prove
power-loss durability or media wear.

## Separate process and service observations

For process accounting, set `pid` to the service's current process ID and take
snapshots while it is alive:

```sh
guest-usage "$pid" > process-before.json
# Run one workload phase.
guest-usage "$pid" > process-after.json
guest-usage process-before.json process-after.json
```

Use the same PID, process start time and guest boot. `guest-usage` reports
CPU ticks, `read_bytes`, `write_bytes`, RSS and high-water samples from
Linux procfs. These task counters are not block-device bytes. `guest-usage`
does not report `rchar` or `wchar`; where a fixture reports those
`/proc/PID/io` fields, they count process I/O calls and still do not identify
device traffic. A falling reported high-water value makes `hwm_growth_kib`
null, so do not use that interval for peak growth.

For a phase-resolved multi-guest report, the offline
[`guest-cost`](GUEST_SCALE.md#phase-cost-verifier) checker accepts a
`forge-guest-cost-input-v1` manifest. Each phase needs its complete load
reports, one `disk-deltas BEFORE AFTER 0` result per device and the matching
process deltas if desired. A zero denominator keeps the raw device bytes;
the checker reconciles its own seed/verify evidence and emits
`forge-guest-cost-v1`. Its `write_bytes_per_unique_seed_byte` field uses the
corpus's unique seed bytes as denominator. For a pure seed phase this is a
seed write ratio. For hits and mixed work it is phase device writes per corpus
seed byte, not phase write amplification; use raw device bytes and state a
denominator matching the measured writes. It is a report validator; it does
not take the snapshots or establish their timestamps, device identity or
phase alignment.

## Keep workload types separate

| Interval | Work and denominator | Interpretation |
| --- | --- | --- |
| Cold populate | Fresh, empty stores; acknowledged unique logical seed bytes. | Compare block writes against the same corpus on each owner, and optionally sum owner bytes for total replica cost. State clearly that the cluster denominator counts input once. |
| Reads | Seed the corpus before the window, then run only the documented verify/read pass. Use `logical_bytes=0` for `disk-deltas`. | Report read bytes, incidental write bytes and flushes separately. There is no write-amplification ratio because no logical writes were requested. |
| Steady-state eviction | Run a bounded workload with the configured retention policy and confirmed replacements. | Report workload acknowledgements and the exact chosen logical-write denominator alongside block bytes. State how duplicates and retries count. Index updates, metadata, reuse and background work remain in the numerator. Mark overlapping repair, growth or eviction work as `kind: mixed` in the `guest-cost` manifest; that label does not attribute writes to one cause. |
| Shutdown | Finish the workload and take a final workload snapshot; stop the service cleanly, sync, then take a separate device snapshot. | The device delta is shutdown/writeback cost plus other activity in that interval. Use a zero logical denominator. Process counters end with the process and cannot account for later writeback. A clean stop is not a power-loss test. |

For read passes, `guest-load scale verify PORT FIRST COUNT CLIENTS` performs
verified reads; see [guest scale](GUEST_SCALE.md) for its setup and report
fields. The in-process [write-cost](WRITE_COST.md) fixture and
[retention-cost](RETENTION_COST.md) experiments can explain process writes,
file allocation and eviction behavior, but their file and process counters
are not substitutes for an isolated device measurement. Existing router
[mirror metrics](MIRROR_METRICS.md) describe RPC and repair activity, not
device bytes.

Use the [streamed owner cost procedure](STREAMED_OWNER_COST.md) for saved
device and flush receipts, and preserve its distinction between a completed
write workload, strict reopen and power-loss durability.
