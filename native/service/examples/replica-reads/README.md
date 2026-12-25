# Replica read and restart trials

Run these local workloads on Linux with an already built Forge service and
the locked Cargo dependencies cached. Use a disposable filesystem for
`TMPDIR`. Record the service revision, driver revision, build profile, CPU
count, memory and filesystem alongside the JSONL. Use the same Rust driver
for comparisons. Historical client parity runs use the same service and
profile with the [stagger driver](https://github.com/desponda/forge-cache/blob/ebd8afbca9c592e6e6f5a980be6c7985593bd0b4/scripts/native-cluster-stagger.mjs)
or [fallback driver](https://github.com/desponda/forge-cache/blob/ebd8afbca9c592e6e6f5a980be6c7985593bd0b4/scripts/native-degraded-read.mjs)
from the pre-retirement checkout.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example replica-reads --bin forge-service
native/service/target/release/examples/replica-reads stagger \
  native/service/target/release/forge-service 8 > stagger.jsonl
native/service/target/release/examples/replica-reads fallback \
  native/service/target/release/forge-service 4 > fallback.jsonl
```

| Subcommand | Workload contract |
| --- | --- |
| `stagger FORGE_SERVICE [WAVES]` | Default eight, range 4–24. Fresh four-triple topologies run in strict-then-two-ack order. Select members 0, 1, 2 and 0. Keep the next group's owner down while the current owner starts and is directly audited. Preserve the exact 4096-byte SHAKE256 corpus, approved status codes, alternating group pairs and hot/latest reads. Keep distinct acknowledged and outage ledgers. Check both survivors, exact overlap and drained repair debt, every acknowledged copy and all off-placement misses. |
| `fallback FORGE_SERVICE [PAIRS]` | Default four, range 1–6. Seed three owners with the same hot object and only owner zero with the sole-copy object. Warm each fresh router and stably observe which peer is next. Run baseline then enabled, reversing the order in every other pair. Stall owner zero for the fixed range. Check exact first-frame bytes, attempt, selection and deadline counters, and the original 4500 ms baseline and 1500 ms enabled predicates. Force both fallback misses before returning to the primary. Saturate four stalled reads, require a payload-free fifth refusal, cancel all four, and verify that four fresh reads recover. |

Both modes print one JSON object, including partial evidence on a failed
trial. They preserve the workload identifiers (`forge-stagger-v1` and
`forge-degraded-read-v1`), phase order, per-request outcomes and timing
units. Rust reports include a driver identifier. The stagger row's legacy
`node` field is null in a Rust run. Benchmarks include the client's
transport and verification costs. Keep the driver identity when comparing
measurements.

The stagger case budget is 75 seconds per policy. Owner recovery allows
12 seconds and at most 64 probe rounds per group. The fallback budget is
65 seconds for the entire run. Counters and reports are bounded. The
fallback mode uses Linux process descriptors to signal only the
disposable owners it started and waits for their kernel stop state.
Children are reaped before their trial directory is removed.

Test expectations are independent of the service. Published SHAKE256
known answers and externally computed fixture digests pin the stagger
payloads. Synthetic tests cover argument bounds, nearest-rank latency,
the fixed schedule, exact status and metric observations, and report
shape. The online modes use real loopback gRPC processes and verify exact
bytes, completion status and endpoint-specific copies. These workloads
exercise one physical host and leave physical write cost, persistent
volume failure and independent network paths to the production gates.
