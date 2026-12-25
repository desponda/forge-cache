# Paired rolling-restart summary

Run the helper against the raw JSONL output from the restart comparison with
locked dependencies available locally.

```sh
cargo run --offline --locked --manifest-path native/service/Cargo.toml \
  --example restart-summary -- /tmp/mxpairs1.log
```

Supply at least two complete pairs of `start MODE` / `end MODE EXIT` blocks
for `service-mx-base` and `service-fair`. Alternate baseline-first and
candidate-first order. The helper reads at most 16 MiB plus an overflow
check byte. It caps line payloads at 1 MiB and accepts at most 64 trials.
A nonzero VM exit marker invalidates the input if present. The helper
reads local logs without starting the service.

Use the same restart-v1 profile throughout a log. The helper requires
matching reported host and workload settings across all trials, including
owner quota, restart trigger and mixed trace hash. Each mode must have
one consistent service binary hash. Keep the actual revision, binary and
host configuration with the raw reports so the comparison can be reproduced.

Each trial must report the complete verified read workload. Write
acknowledgments, explicit capacity refusals and their reasons, verified
readback, read and write item rates, and successful latency sample counts
must agree with the workload record. The candidate must complete
every write and show simultaneous verified read/write progress during
owner startup. A baseline failure can reflect explicit
`ResourceExhausted` refusals or missing startup overlap despite all writes
being acknowledged and verified. The helper checks the reported independent
storage verdict, sentinel verification, zero final debt and per-process RSS
accounting.

The report gives the median and range for each mode and the paired
candidate-minus-baseline deltas. A p99 requires successful calls. A
statistic with no eligible samples has null median, min and max and a
sample count of zero. A paired latency delta requires a sample from both
sides. The report keeps total sampled RSS separate from the sum of
individual process lifetime high-water marks, which can occur at different
times and exclude the stopped owner instance.

Two metrics end at the first observed empty-debt snapshot. One starts at
owner readiness and can include remaining measured traffic and readback.
The other starts at mixed invocation completion. Both include observation
delay. Compare these intervals with the startup overlap and traffic
counters before attributing a change to repair performance.

Logical owner-byte bounds use three copies per full key and one or two per
partial key. The candidate bounds coincide because all candidate keys are
complete. Seed and candidate objects use the profile's blob size. The
three sentinel copies each use 32 KiB in both profiles. These are logical
payload totals. Filesystem allocation and physical device writes require
separate measurements.

This is a single-physical-host comparison of process restart behavior.
Persistent-volume durability, failure across physical hosts and
multi-host availability remain separate [production gates](PRODUCTION.md).

Run the parser, validation and accounting tests with:

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --example restart-summary
```
