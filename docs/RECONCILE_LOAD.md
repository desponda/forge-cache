# Live reconciliation under foreground reads

Run from the repository root on a trusted Linux host with cached Cargo dependencies. Use release builds and point `TMPDIR` at the disposable filesystem under test. Record the service revision, driver, build profile, CPU count, memory and filesystem alongside the JSONL.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example reconcile-replay
service=native/service/target/release/forge-service
native/service/target/release/examples/reconcile-replay "$service" > reconcile-load.jsonl
```

Append an optional seed count of 64–384 after the service path. The default is 192. The Rust tonic client retains the `forge-reconcile-load-v1` workload identifier and emits `driver: "rust-tonic"` and `node: null`. Compare runs with matching drivers, row counts, payload sizes, binary profiles and filesystems. See [live reconciliation](RECONCILE.md) for the operator workflow and failure semantics.

## Workload and oracle

- The fixture starts one fresh strict router and three standard owners on loopback. It generates 4, 16 and 64 KiB payloads and writes them directly to selected owners. The initial ledger mixes one, two and three copies. These writes do not create router repair records. Two fully replicated 16 KiB blobs are reserved for foreground reads.
- Two independent client connections read the reserved blobs continuously, checking every successful payload byte for byte. Each lane has one request outstanding and waits four milliseconds after receiving a reply. The fixture measures an initial 750 ms baseline without reconciliation. It keeps the same readers running across both sweeps and all between-page work.
- Every CLI invocation requests 32 rows. The oracle sorts the complete fixture ledger by digest and calculates the next page, copy count and logical bytes independently. It forwards the cursor verbatim and checks each command's counters and whether it should return a continuation.
- After the first page, the harness compares all three owner inventories to the expected replicas. It then writes four new incomplete keys below the page boundary and four above. These inserts are made between CLI page invocations while foreground reads continue. The remaining first-pass pages must restore the above-boundary keys and leave the below-boundary copies missing. Starting a second full sweep must restore precisely those remaining copies.
- At each audit, the harness walks each owner's separate paginated HTTP inventory, checking every digest and size against the ledger. After the second pass it reads all payloads directly from all three owners and verifies exact bytes. A foreground error, missed page, wrong counter, unexpected inventory row or failed final copy causes a nonzero exit.

## Reading the report

`passes[].pages` records each CLI child interval and the reported counters. Pass summaries include nearest-rank page latencies, repairs per second, logical verification bytes per second and restored logical payload bytes per second. These rates use the sum of the command intervals, including process startup and connection setup. Restored bytes count each missing replica's payload separately and come from the checked fixture ledger. Pass wall time also includes work between invocations, such as the first-page audit and inserts.

Foreground summaries count only requests that start and finish inside the baseline or a single page command. Reads that cross a command boundary are checked for correctness but excluded from that window's rate and latency. Each reader must make successful timed progress in the baseline and in both passes. The row retains raw read samples, per-lane error counts, rates and p50, p95, p99 and maximum latency. With fewer than 100 samples in a window, nearest-rank p99 is the maximum.

The fixture runs at most five child processes at a time, one maintenance command at a time and two foreground read lanes. It bounds CLI output, HTTP page bodies, inventory traversal and foreground samples, and operates under a 60-second run budget. It reaps its children before removing temporary stores. Error rows preserve partial results.

This loopback workload measures live sweep cost with synthetic reads and controlled between-page inserts. Logical payload bytes do not measure disk or network traffic. The fixed baseline order, dashboard opt-in, small catalog and shared storage host limit interpretation. Sustained write contention, persistent-volume behavior, concurrent maintenance, host failures and queue pressure remain separate [production gates](PRODUCTION.md#evidence-required-before-release).
