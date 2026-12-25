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
2. Invoke the mixed runner with the member offline. The restart trigger is more than 32 verified group 0 items selected from owners above the initial metric sample. Four reader warmups can contribute at most eight items each. The driver polls every 5 ms and rejects an invocation that finishes before the trigger. Restart the member on its original directory and port and confirm its original store identity.
3. Require the mixed result to pass and the authority's queue to drain. The mixed runner checks its acknowledged writes through the router. Read the sentinel directly from all three assigned owners and compare every byte. Reap the router and all owners before running the offline verdict, which compares the stopped replicas, including the sentinel.

The regular mixed corpus can store 136 objects of 32 KiB per group. With the sentinel, its group has at most 137 objects and 4,489,216 logical payload bytes. The fixture keeps the 8 MiB, 256-object and 1,024-part limits per store. It uses at most 13 serving children and one short-lived repair status child, all on IPv4 loopback. The restart driver applies a 52-second deadline within the parent driver's 55-second budget.

The mixed JSONL row reports verified calls and items, latency, refusals and read/write overlap. The restart row reports startup time, intersection of the owner startup with the mixed invocation, and whether the mixed invocation was still running at readiness. It also counts verified group 0 items between the trigger and readiness samples. This sampling interval can include post-write readbacks. The mixed invocation includes setup and final verification, so its overlap is distinct from the mixed runner's timed read/write overlap. The first empty repair snapshot after readiness includes observation delay.

This is a single-host process restart with bounded synthetic traffic. Sustained device load, cross-host recovery, and production failure domains remain separate [release gates](PRODUCTION.md#evidence-required-before-release).
