# Repair isolation across two groups

`rejoin-load --isolation` measures how quickly one group clears its durable obligations while another group still has an unavailable owner. The baseline at `aa0f8854143bf740f31f7d795a5e95c1837b2223` defers an unavailable group for the current page and sleeps globally for 100 ms after a transient failure. The candidate moves the delay to a per-group cooldown across pages. The comparison tests whether the ready group drains sooner while the worker keeps its single active job and existing per-object pacing.

## Run a paired comparison

On Linux, build the driver once with locked offline dependencies. Use release service binaries from separate baseline and candidate checkouts. Run on the same host and filesystem with a private `TMPDIR` and save the complete JSONL output from each invocation.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example rejoin-load
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --example rejoin-load
bench=native/service/target/release/examples/rejoin-load
"$bench" "$baseline" --isolation > baseline-1.jsonl
"$bench" "$candidate" --isolation > candidate-1.jsonl
```

Set `baseline` and `candidate` to absolute executable paths. Run at least six pairs and alternate which binary goes first. Record the revisions, Rust version, kernel, CPU, RAM and filesystem. Match the workload SHA-256 and initial debt across runs, and keep every trial and refusal. Compare paired deltas and report median and range. Each invocation owns private stores and supervised loopback children and has a 48-second run deadline. Leave the [default and quick profiles](REJOIN_LOAD.md) for the foreground rejoin comparison.

## Schedule and checks

1. Start six standard owners, the authority, and two edges. Warm four client connections. Stop the first owner in each group and wait for both exits.
2. Issue 192 distinct 32 KiB writes through both edges. Require all acknowledgements, a live durable queue with exactly 96 entries per group, and one successful degraded status check for each group. The initial 192 obligations span 12 full pages at 16 rows per page.
3. Restart only the group 1 owner on its original port and directory. Issue no further uploads. Poll the authoritative repair completion counters every 50 ms and require exactly 96 group 1 completions with zero group 0 completions. The live queue must then show `[96, 0]` before group 0 is allowed to restart.
4. Restart the group 0 owner and require the live queue to become empty. Read all 192 acknowledged objects byte for byte through clean EOF directly from every assigned owner. Require 576 copies before reporting success.

## Interpret the report

`group1ReadyToObservedDrainMs` covers the group 1 address announcement through the first metric observation of its final committed completion. The 50 ms polling interval plus scrape and scheduling time makes it an observation bound. The subsequent independently sampled queue proves the blocked group still owes all 96 entries and is outside the measured interval. `group0RepairFailuresFromBeforeGroup1Restart` counts failed repair attempts from the sample immediately before starting group 1 through the drain observation. Its window includes owner startup. Report this alongside the drain time to show the amount of blocked work during recovery.

The JSONL also includes the initial write outcomes, exact queue checkpoints and verified copy count. A missing final row or any refusal invalidates a latency comparison for that run. This fixture covers two local outages with a fixed backlog and no new writes during the drain interval. Persistent-device contention, cross-host failures and sustained repair under ongoing writes remain separate [production gates](PRODUCTION.md#evidence-required-before-release).

## Six local pairs

Baseline `aa0f885` and candidate `bca67db`, release builds with rustc
1.101.0 targeting aarch64-unknown-linux-musl. Linux 7.3.9 ARM64 VM, four
virtual CPUs, 4 GiB RAM, tmpfs. The order reversed every pair. Other
builds ran on the host. All 12 runs used workload
`1b56571dd9100d5d56d6dbd1b2b2bee33a9d2b4a1def4afd1013d3bb35aaeec9`.
Each acknowledged 192 writes, preserved 96 obligations for the unavailable
group after the other drained, and verified 576 copies after both returned.

| Measurement | Global delay | Per-group delay |
| --- | ---: | ---: |
| Median observed drain, ms | 3,214 | 3,072 |
| Range, ms | 3,151–3,270 | 2,983–3,167 |
| Unavailable group failures in the window, every run | 11 | 12 |

Paired savings were 186, 13, 75, 150, 270 and 203 ms, median 168 ms.
One difference was smaller than the polling interval. The modest improvement
cost one more unsuccessful attempt per run. The worker still waits for
in-flight operations and must visit each page in order. This result does
not establish an outage latency bound.
