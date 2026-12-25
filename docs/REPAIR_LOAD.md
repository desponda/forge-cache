# Repair lag under foreground load

Run from the repository root on a trusted Linux host with cached Cargo dependencies and a release service binary that supports [two-ack mirrors](decisions/0009-rolling-restarts.md). Use a disposable local filesystem for the native stores. Record the service revision, driver, build profile, CPU count, memory and filesystem with the resulting JSONL.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example rolling-replay
service=native/service/target/release/forge-service
native/service/target/release/examples/rolling-replay repair "$service" > repair-load.jsonl
```

Append an optional acknowledgement window of 1,000–6,000 ms after the service path. The owner stays down for the survivor checks after the cohort freezes. `timesMs.stoppedDuration` includes those checks. The default window is 4,000 ms, preceded by 1,250 ms of all-owner traffic. The Rust tonic client retains the `forge-repair-load-v1` workload identifier and emits `driver: "rust"` and `node: null`. Compare runs with matching drivers, outage lengths and build profiles. See the [rolling restart fixture](VERIFICATION.md#rolling-owner-restarts) for strict-mode comparison and repeated member loss.

## Workload

The harness starts a two-ack router and one triple. It writes and verifies a fixed file and stdout blob, then publishes one action that references both. Two independent writer connections each send one fresh 8 KiB CAS blob at a time and wait 50 ms after each reply. Two independent reader connections wait 12 ms after each reply. One reads the fixed file and the other reads the most recently acknowledged blob. A separate lane checks the pinned action every 25 ms after its previous lookup. Foreground requests run without retries. Rates depend on the reply times.

The harness kills owner 0 with SIGKILL and waits for it to exit. All five lanes keep issuing requests through the outage and while the service reopens that same directory and port. The fixed outage cohort contains fresh writes issued and acknowledged after confirmed exit and before the cohort freezes. While the owner is still down, the harness checks that both survivors list every cohort digest as present. Foreground writes continue during these checks, and any further acknowledgement enters the complete ledger.

## Reading the report

- `missingCopies` records counts inferred from fresh cohort writes during the outage. Each such write started after the process exited, so the stopped owner could have committed none of those digests. After restart, each point is a direct owner `FindMissingBlobs` RPC for the complete ledger frozen when the probe was issued. `outageOutstanding` counts the fixed cohort's missing copies. `outstanding` counts all missing copies on the returning owner for that probe's ledger. A failed probe leaves both values null. The issued and observed offsets bound when the owner performed the lookup.
- Subtract `timesMs.restart` from `firstOutageZero` for the first observed metadata convergence of the outage cohort. `convergedUnderLoad` is a zero for the entire sampled ledger after at least one second of resumed load. Both are observation bounds. The harness probes about every 200 ms and calls neither repair commands nor router presence RPCs. The counts describe acknowledged payloads on one member. They do not count queue records, partial writes from failed RPCs or bytes written to disk.
- Each foreground sample includes the phase at dispatch and at completion, its latency in milliseconds, and a numeric gRPC status with either RPC or item scope. Summaries group by dispatch phase, retain failures in all-reply percentiles, and also give successful-only p50, p95, p99 and maximum. Use the sample count when interpreting tails. With fewer than 100 samples, nearest-rank p99 is the maximum.
- After convergence under load, the harness stops offering requests and awaits in-flight replies. A final presence check includes their acknowledgements. It then reads every acknowledged blob from each owner, compares exact bytes against the generated fixture and rechecks the pinned action. `verifiedCopies` must equal the acknowledged ledger size on all three owners. A successful run also requires every foreground lane to complete a successful request entirely within each healthy, outage and recovery phase.

The workload offers at most 960 fresh writes and 2,500 requests per read or action lane. It uses one outstanding request per foreground lane and keeps each probe below the wire item and message limits. Each owner has a 16 MiB logical quota with eviction disabled. Recovery under load has 15 seconds from the restart request. The run has a 45-second budget and reaps the owners and router before removing their temporary stores. The JSON row retains partial measurements when an assertion fails.

This workload exercises a single synthetic cache on one host. The direct presence probes and foreground client work can affect measured latency. Host loss, connected stalls, queue saturation, device writes and sustained recovery on persistent independent volumes require separate measurements. See the [production gates](PRODUCTION.md#evidence-required-before-release).
