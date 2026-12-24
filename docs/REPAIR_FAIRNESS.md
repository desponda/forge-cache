# Repair fairness across shard groups

Run from a clean checkout on Linux with Node 24 and the locked dependencies.

```sh
npm ci --ignore-scripts
cargo build --locked --release --manifest-path native/service/Cargo.toml
node scripts/native-repair-fairness.mjs native/service/target/release/forge-service > repair-fairness.json
```

The fixture runs a control and blocked profile in separate private directories. For repeated pairs, alternate the default order with `--blocked-first`. Compare on the same binary, CPU and filesystem. Each profile has a 60-second budget and allows up to 25 seconds from the strict router restart for the recoverable groups to finish.

## Workload and assertions

- Start four three-owner groups. Stop the first member in each of the first three groups. Both profiles admit eight distinct 1 KiB blobs per group in groups 1 and 2. The blocked profile first admits another 48 in group 0. Group 3 gets one fully replicated control blob. Check every acknowledgement and reconcile each group's degraded-write counter and [repair status](REPAIR_STATUS.md) with this ledger.
- The blocked keys sort before every group 1 and 2 key by digest. Kill the seed router, restore the first members of groups 1 and 2, and verify directly that they still lack their cohorts. Leave the first member of group 0 offline throughout both profiles. Reopen the same authority in strict mode to start at the beginning of the durable queue. The measurement window has no foreground writes or reads through the router.
- Observe both recoverable groups complete exactly eight jobs each and have zero debt. Group 0 retains its entire cohort in the blocked profile and never completes a job. Verify exact bytes for all acknowledged digests directly on every live replica. Contradictory queue, counter or payload observations fail the run.

## Reading the profile

Samples record the time before and after each [mirror-metrics](MIRROR_METRICS.md) request, relative to starting the strict router. The harness polls about every 250 ms. The first observation of a completion is an upper bound. `blockedBeforeRecovery` is the number of group 0 failures observed in the last sample before either other group had reported a completion. `observedCompletionDifferenceMs` subtracts the control's first observation of both groups finishing from the blocked profile's observation. Preserve the individual samples and the run order when interpreting the difference.

The first peer of group 0 is absent, so a failed job can make at most one owner read attempt there before stopping. These job counters bound attempts. They do not count TCP connections. The fixture rejects failure rates above one per 100 ms, allowing one job across a sample boundary. It separately checks the actual ByteStream load deltas on reachable owners. Each repaired blob requires one read from each surviving peer and two reads from the returning peer, one miss and one verification read. The observed total must be 32 loads per recovered group and zero from the live peers of groups 0 and 3. The owner load counters do not count writes. The successful known-missing path issues one write per repaired blob.

## Expected behavior and limits

The current worker visits debt in digest order and advances its cursor after a failed attempt. Each small blocked job includes 11 ms of pacing and 100 ms of transient backoff, so 48 immediate failures can impose about 5.3 seconds before later digests on the first pass, plus RPC and scheduling time. This is a model of head-of-line delay. A finite blocked prefix still permits forward progress. The fixture tests that distinction with a bounded recovery deadline. Real Linux measurements are pending.

This single-host workload uses stopped processes and quiesced clients. Connected stalls, continuously replenished debt, persistent device contention and independent host failures need separate trials.
