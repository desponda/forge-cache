# Paired rolling-restart summary

Run the helper against the raw JSONL output from the restart comparison:

```sh
cargo run --locked --manifest-path native/service/Cargo.toml --example restart-summary -- /tmp/mxpairs1.log
```

The input must contain complete `start MODE` / `end MODE EXIT` blocks for `service-mx-base` and `service-fair`. Trials must be paired, with order alternating baseline-first and candidate-first. The helper limits input to 16 MiB, each line to 1 MiB and the run to 64 trials. It does not execute the service or access the network.

Within each pair it requires identical host and workload settings, including the mixed trace hash. It reconciles attempted and acknowledged write counts, exact read totals, storage candidate counts, the reported independent owner-summary check, process RSS totals, and zero final repair debt. The candidate must pass every mixed and restart gate, verify every acknowledged item, and have all candidate keys on all three replicas. A baseline can fail only through explicit `ResourceExhausted` refusals or through zero successful read/write overlap after all writes were acknowledged and read back.

The report includes median and min/max for each mode and paired candidate-minus-baseline deltas. Latency fields with no successful samples are omitted from the numeric set and reported as `median: null`, `min: null`, `max: null`, `n: 0`; the helper does not infer latency from refused attempts. It summarizes successful read and write rates, their available p99s, startup overlap, repair drain time, total RSS and summed process lifetime HWM.

Storage verdicts give unique full, partial and absent candidate key counts, not exact partial-copy counts. The helper therefore reports lower and upper bounds for logical bytes across owner replicas. Candidate bounds must match because all candidate copies are complete. Partial baseline candidates contribute one copy to the lower bound and two to the upper bound. These values are logical payload totals reconstructed from the fixed blob size and copy counts; they are not filesystem allocation or device-write measurements.

The helper’s unit tests cover alternating pair order, settings drift, failed candidates, refusal-only baseline failures, storage count reconciliation, debt drain and null latency for zero successful writes. Run them with:

```sh
cargo test --locked --manifest-path native/service/Cargo.toml --example restart-summary
```

