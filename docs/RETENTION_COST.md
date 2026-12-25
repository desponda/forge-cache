# Retention cost under CDC churn

`retention-cost-v1` runs one binary per process. Build the **same example source** against each revision. Use separate clean checkouts and target directories. If the baseline predates the example, copy only `native/service/examples/retention-cost/main.rs` into its corresponding example directory before building.

```sh
CARGO_BUILD_JOBS=1 cargo build --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example retention-cost
TMPDIR=/dev/shm timeout 48s native/service/target/release/examples/retention-cost \
  "$(git rev-parse HEAD)" > retention-cost.json
```

Build outside the timed run. Run the two binaries separately on the same quiet four-CPU Linux host and filesystem. Use a tmpfs with at least 2 GiB capacity for the reference experiment. Alternate revision order across pairs and retain raw reports. Every invocation uses fresh stores and emits one JSON record after all checks pass. Keep output files outside the temporary stores.

```sh
native/service/target/release/examples/retention-cost compare baseline.json candidate.json
```

The comparison checks workload and outcome parity before reporting a candidate-to-baseline elapsed ratio per profile. The input reports also contain CPU, latency and I/O results.

## Workload

Each policy and API combination has its own store. The policies are FIFO and second chance. The APIs are single `RetainingStore::put` and grouped `RetainingStore::put_batch`. The four profiles each start with 12 objects and a byte quota equal to their distinct CDC payload. The audited retaining store handles 96 write turns. Every turn reads one of three fixed hot keys. Single writes submit one fresh object. The grouped call submits a fresh object, a hot key and a second fresh object in that order. Success counts include duplicate puts, and a refusal is specific to that item. Compare revisions **within** each API and policy.

Objects reuse a deterministic 384 KiB prefix, with a one-byte insertion before it for one quarter of IDs. A distinct pseudorandom tail ranges from 48 to 96 KiB. The report includes shared CDC bytes observed between a plain and a shifted object. The separate joined-gap preflight requires a 14 KiB replacement to span an 8 KiB hole and the neighboring 8 KiB victim. It runs through each API and policy before timing. Sustained outcomes separately report tail and gap replacements, including candidates, inspections and popularity rotations.

After each timed replay, reopen the store and rerun its audit. Check every fixture object for exact bytes when present, reject any unacknowledged resident, reconcile resident counts with inventory, and require the final turn's successful keys to survive. The trace fingerprint binds observed hot hits, per-item admissions/refusals and reopened resident IDs. Compare workload version, shared chunk bytes, quota and the complete `outcomes` object across matched profiles before interpreting timings. Keep behavior changes visible and investigate differing outcomes before attributing gains to CPU savings.

## Measurements

The timed interval includes writer calls, hot probes and trace bookkeeping. It excludes generation, initial population, preflight, reopening and audit. Each profile reports elapsed nanoseconds, per-call p50/p95/p99 write latency, process user and system CPU ticks from `/proc/self/stat`, and `/proc/self/io` deltas. CPU ticks use the host's `CLK_TCK` and can be coarse for short runs. Process counters include bookkeeping and the counter sampling reads. File deltas cover apparent and allocated index and payload bytes, indexed payload, committed extent and unpublished tail. They are net changes, so reuse and overwrites can leave them at zero. Process I/O and tmpfs allocation do not measure device writes.

Use paired elapsed and CPU changes with all committed counts intact. Report variance, especially when a profile fits only a few CPU ticks. The deadline checks between synchronous operations and the external 48-second process limit bound the reference run. This synthetic fixture covers audited single-process storage and provides no persistent-device or multi-client latency measurement.
