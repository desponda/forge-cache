# Staggered cluster restarts

Run from the repository root on a trusted Linux host with the locked Cargo dependencies cached. Use the same release binary for both policies. Put `TMPDIR` on a disposable test filesystem and record the service revision, client driver, build profile, CPU count, memory and filesystem with the JSONL.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example replica-reads
native/service/target/release/examples/replica-reads stagger \
  native/service/target/release/forge-service > stagger.jsonl
```

The optional wave count after the service path accepts 4–24 waves per fixed block and defaults to eight. Each case creates four groups of three, the smallest supported initial layout above two groups. Strict mode runs first on fresh stores, followed by two-ack mode on another set of fresh stores. The Rust driver starts the router directly with four triples and uses Tonic for gRPC. [Workload contract](../native/service/examples/replica-reads/README.md)

## Schedule and payloads

Warm all groups, then kill group 0's selected owner. Before each current owner restarts, kill the selected owner in the next group and run a block with both down. Start the returning owner on its original port and directory while sending traffic to all four groups. Keep the next group down until its own turn. The selected members for groups 0–3 are 0, 1, 2 and 0. Each group loses at most one member. The last group has a single-outage block before its restart. A final all-online block checks normal behavior.

Each wave sends one singleton CAS read and one fresh 4 KiB CAS write per group. Two group pairs run in alternating order with at most four foreground calls in flight. Reads alternate between a fixed hot blob and the latest acknowledged blob for that group. The client checks exact bytes and the reply digest for every successful read. Expected placement comes from the synthetic digest and initial bucket rule. Waves run during startup and recovery polling. The fixture takes its exact repair-debt sample at a wave boundary.

## Refusal, repair and integrity

A strict write issued while that group's selected owner is confirmed down must fail. Two-ack mode must acknowledge some writes during every group's outage. Both modes must serve verified reads in every group state, and all baseline and final block requests must succeed. For each outage cohort, the fixture checks both surviving copies directly before restarting the member. It then reads the returning owner directly until every blob acknowledged before that restart is present and exact. Foreground writes in that group must also resume before it is marked online.

During the first two-group overlap, the fixture compares the router's [repair-status report](REPAIR_STATUS.md) against the independently counted degraded acknowledgements by group, count and byte size. After the final block it waits for an empty queue. It then reads every acknowledged blob directly from all twelve owners and verifies all three intended copies and every off-placement miss. Foreground write keys are used once. The fixture issues neither repair commands nor immutable retries. Rejected requests can leave valid partial copies outside the acknowledged ledger.

## Reading the output

The `forge-stagger-v1` JSONL row contains both cases, the ordered fault events, initial overlap and final queue samples, and each returning owner's checkpoint and observation times. Subtract a restart's `startedMs` from `checkpointVerifiedMs` for an observed upper bound on recovery. The checkpoint contains all writes acknowledged by that group before launch. The final audit also covers acknowledgements made while owners were returning. Rust rows identify the client in `driver` and leave the legacy `node` field null.

Each group's `byState` includes read and write success rates and p50, p95 and p99 for both all replies and successful replies. The state is the group's state at dispatch. `online` may include an outage in another group. Individual samples retain their wave and stage for filtering. A nearest-rank p99 from fewer than 100 samples is the maximum. Measurements are closed-loop and include gRPC and client verification time. Recovery rounds extend the next group's outage, so the two policies can offer different request counts. Use the stage and sample counts alongside the latency and availability summaries.

Each policy has a 75-second case budget. Recovery at a returning owner has a 12-second budget and at most 64 probe rounds. At most thirteen serving processes and one diagnostic command run at once. A failed assertion emits available evidence and exits nonzero. Temporary processes are reaped before deleting the stores.

The fixture exercises process loss, immutable reads and write acknowledgements on one loopback host. It leaves independent failure domains, connected stalls, network partitions, mutable action updates and physical disk costs to separate tests. See the [outage matrix](MATRIX.md), [rolling restart verification](VERIFICATION.md#rolling-owner-restarts) and [production gates](PRODUCTION.md#evidence-required-before-release).

## Linux verification

The recorded run used the Node 24.24.0 driver on Linux ARM64 7.3.9 with four virtual CPUs, 4 GB RAM and tmpfs. The default eight-wave schedule completed all 256 strict reads. It accepted 184 writes and rejected 72 with UNAVAILABLE. Two-ack mode completed all 756 reads and 756 writes including recovery traffic. The overlap snapshot counted 24 pending repairs and the final snapshot counted zero. Recovery extends the foreground loop, so totals across modes are unsuitable for throughput comparisons. Both cases verified acknowledged bytes after rejoin.
