# Mixed foreground traffic during an owner restart

`readwidth-load --restart` runs the mixed BatchReadBlobs and BatchUpdateBlobs workload against a fresh four-group router. Each group has three standard owners, and the router uses two acknowledgements. One invocation runs one parallel setting. The default is serial and `--on-first` selects parallel dispatch for this profile.

## Run on Linux

Build from the integrated checkout with cached dependencies. Use a private `TMPDIR` on the same filesystem for every run. Keep the service binary, quick setting and workload digest fixed when measuring the effect of parallel dispatch.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example readwidth-load
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example readwidth-load
service=native/service/target/release/forge-service
bench=native/service/target/release/examples/readwidth-load
"$bench" "$service" --restart --quick
"$bench" "$service" --restart > restart-serial.jsonl
"$bench" "$service" --restart --on-first > restart-parallel.jsonl
```

Alternate order across at least six pairs. Keep complete reports, including refusals and failed runs, and record the revision, toolchain, hardware, filesystem and competing host work. For a baseline and candidate binary comparison, use the same driver and flags for both. See the [healthy matrix](READWIDTH_LOAD.md) for the separate steady-state width comparison.

## Schedule and evidence

1. Start 12 owners in private stores and enroll the router. Record and stop group 0's third member and collect its exit. Upload one separate 32 KiB sentinel routed by the first digest byte modulo four. The authority's repair snapshot must contain that single obligation in group 0 before the mixed invocation starts.
2. Invoke the mixed runner with the member offline. After seeding and warmup, poll all four reader lanes and both writer lanes once. Signal the restart immediately. Restart the member on its original directory and port and confirm its original store identity. Require at least one successful measured read and one successful measured write whose RPC intervals intersect each other during owner startup.
3. Require the mixed result to pass and the authority's queue to drain. The mixed runner checks its acknowledged writes through the router. Read the sentinel directly from all three assigned owners and compare every byte. Reap the router and all owners before running the offline verdict, which compares the stopped replicas, including the sentinel.

The regular mixed corpus can store 136 objects of 32 KiB per group. With the sentinel, its group has at most 137 objects and 4,489,216 logical payload bytes. The fixture keeps the 8 MiB, 256-object and 1,024-part limits per store. It uses at most 13 serving children and one short-lived repair status child, all on IPv4 loopback. The restart driver applies a 52-second deadline within the parent driver's 55-second budget.

The mixed JSONL row reports verified calls and items, latency, refusals and read/write overlap. The restart row reports startup time, intersection of the owner startup with the mixed invocation, and whether the mixed invocation was still running at readiness. The field `verifiedReadWriteStartupOverlapMs` gives the longest simultaneous intersection of a fully successful measured read, a fully acknowledged write and owner startup. Warmup and final readbacks cannot satisfy this check. The first empty repair snapshot after readiness includes observation delay and any remaining mixed traffic. `memoryAfterDrain` samples RSS and process lifetime high-water marks before the final sentinel probes. High-water marks can occur at different times. The sample covers the restarted process and excludes the previous instance.

This is a single-host process restart with bounded synthetic traffic. Sustained device load, cross-host recovery, and production failure domains remain separate [release gates](PRODUCTION.md#evidence-required-before-release).

## Bounded write admission

With parallel lookups enabled, several readers can continuously fill the
four shared outbound unary slots. A batch update used to refuse as soon
as it found no slot. Each admitted update now uses the same shared
100 ms window as reads. Reserve before cloning a sub-batch. Later
members can still use a free slot immediately after that window. A local
timeout returns RESOURCE_EXHAUSTED even if earlier replicas committed.
The request never treats local pressure as an owner outage. Keep
serial per-item filtering and record debt before degraded success.

Six alternating pairs on four ARM64 Linux 7.3.9 virtual CPUs with 4 GiB
RAM and a private 2 GiB tmpfs used the same release driver and
`--restart --on-first` throughout. Build the baseline service at
`da5fbae`. Build the candidate at this change. The trace SHA-256 was
`2e8d3288dd6185c30044d1fa5c33fca93513fcaedd8d6b0aba423afe29d149dc`.
Each trial ran 64 calls per client. Retain nonzero experiment exits
as failed observations.

| Per-trial measure | Baseline median (range) | Candidate median (range) |
| --- | ---: | ---: |
| Verified read calls of 256 | 256 (256–256) | 256 (256–256) |
| Acknowledged write calls of 128 | 0 (0–0) | 128 (128–128) |
| Verified read p99, ms | 14.17 (13.00–15.87) | 15.38 (14.09–16.79) |
| Acknowledged write p99, ms | No acknowledgements | 28.58 (26.85–31.61) |
| Router lifetime peak RSS, KiB | 11,832 (11,564–12,176) | 12,012 (11,976–12,488) |

All six baseline trials failed the overlap check. Every write hit a full
unary queue. Each candidate trial acknowledged 512 distinct items,
verified all three copies after the queue drained and had at least
3.5 ms of simultaneous successful traffic during startup. The extra read
latency includes the cost of completing concurrent writes. The workload
ends after a fixed number of attempts, so the measured durations differ.

The default serial mode keeps immediate admission. One exploratory
serial run acknowledged 336 items but failed the startup overlap check.
Do not infer default-mode restart availability from the opt-in trials.
