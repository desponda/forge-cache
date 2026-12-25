# Repair fairness across shard groups

The offline-peer comparison below used individual completion transactions. The current worker normally retires verified work at page end. When a connected repair stalls, a ready second group on the same page can make and commit progress independently. See the [connected-stall workload](STALL_COST.md) for the separate timing evidence.

Run from a clean checkout on Linux with the locked Rust dependencies cached.
Extract the measurement record after the Cargo test succeeds.

```sh
cargo test --offline --locked --release --manifest-path native/service/Cargo.toml \
  --test repair_contracts fairness:: --show-output > repair-fairness.log &&
sed -n '/^{.*"workload":"forge-repair-fairness-v1"/p' repair-fairness.log > repair-fairness.json
```

The fixture runs a control and blocked profile in separate private directories.
For repeated pairs, alternate the default order with `FORGE_TEST_REPAIR_BLOCKED_FIRST=1`
before the Cargo command. Use the same release build, driver, CPU and filesystem
for a comparison. Each profile has a 60-second budget and allows up to
25 seconds from the strict router restart for the recoverable groups to finish.
The Rust record identifies its driver and reports whole milliseconds.

## Workload and assertions

- Start four three-owner groups. Stop the first member in each of the first three groups. Both profiles admit eight distinct 1 KiB blobs per group in groups 1 and 2. The blocked profile first admits another 48 in group 0. Group 3 gets one fully replicated control blob. Check every acknowledgement and reconcile each group's degraded-write counter and [repair status](REPAIR_STATUS.md) with this ledger.
- The blocked keys sort before every group 1 and 2 key by digest. Kill the seed router, restore the first members of groups 1 and 2, and verify directly that they still lack their cohorts. Leave the first member of group 0 offline throughout both profiles. Reopen the same authority in strict mode to start at the beginning of the durable queue. The measurement window has no foreground writes or reads through the router.
- Observe both recoverable groups complete exactly eight jobs each and have zero debt. Group 0 retains its entire cohort in the blocked profile and never completes a job. Verify exact bytes for all acknowledged digests directly on every live replica. Contradictory queue, counter or payload observations fail the run.

## Reading the profile

Samples record the time before and after each [mirror-metrics](MIRROR_METRICS.md) request, relative to starting the strict router. The harness polls about every 250 ms. The first observation of a completion is an upper bound. `blockedBeforeRecovery` is the number of group 0 failures observed in the last sample before either other group had reported a completion. `observedCompletionDifferenceMs` subtracts the control's first observation of both groups finishing from the blocked profile's observation. Preserve the individual samples and the run order when interpreting the difference.

The first peer of group 0 is absent, so a failed job can make at most one owner read attempt there before stopping. These job counters bound attempts. They do not count TCP connections. The fixture rejects failure rates above one per 100 ms, allowing one job across a sample boundary. It separately checks the actual ByteStream load deltas on reachable owners. Each repaired blob requires one read from each surviving peer and two reads from the returning peer, one miss and one verification read. The observed total must be 32 loads per recovered group and zero from the live peers of groups 0 and 3. The owner load counters do not count writes. The successful known-missing path issues one write per repaired blob.

## Expected behavior and limits

After a transient peer failure, the worker keeps the 100 ms backoff and defers the same group for the rest of the 16-row page. It advances to the original highest key and rotates the first candidate each sweep. Every row leads within 16 sweeps of a stable page. A rejoined member may wait an extra sweep. Changing page contents preclude a per-key deadline.

This single-host workload uses stopped processes and quiesced clients. The connected-stall comparison also uses a fixed backlog on one host. Continuously replenished debt, persistent device contention and independent host failures remain open.

## Historical Linux comparison

These measurements used the Node driver available in Git at
`cb86176:scripts/native-repair-fairness.mjs`.

Two alternating release runs per version used Linux ARM64 7.3.9 with four virtual CPUs, 4 GB RAM, tmpfs and Node 24.24.0. With 48 blocked entries, the worker at `b03b0e3` completed the other groups after 6,135 and 6,182 ms. Deferring repeated attempts reduced this to 761 and 764 ms. Failed attempts observed at completion dropped from 48 to three. All 48 obligations remained durable. Controls without the blocked prefix took 256 and 516 ms before and 259 and 517 ms after. The 250 ms poll interval limits precision.
