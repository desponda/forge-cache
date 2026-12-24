# Scrub during an owner outage and repair restart

The [Rust fixture](../native/service/tests/outage_scrub.rs) starts one cluster router and three standard owners on trusted IPv4 loopback. Both router processes use two-ack admission. Every owner enables the inventory used by [scrub](SCRUB.md).

Run from the repository root on Linux with the locked Cargo dependencies already cached.

```sh
cargo test --manifest-path native/service/Cargo.toml --locked --offline \
  --test outage_scrub -- --nocapture
```

1. Publish a seed through the router and verify it on all three owners. Kill one owner and submit 18 distinct blobs through the router. Require every item to be acknowledged, the degraded-write counter to increase by 18, and exact reads of the full 19-object ledger on both survivors and through the router. Launch those reads alongside scrub. The unavailable inventory must make scrub exit nonzero with an empty standard output.
2. Reopen the absent owner's original directory on its original port with a two-object quota. The seed occupies one slot. Wait for exactly one background repair completion and independently read the returning owner to identify the 17 missing blobs. Run scrub alongside another routed read and require the report to name exactly those digests, sizes and the missing port.
3. Kill the router in this partial repair state. Open its stopped action authority and compare the full durable repair queue with the observed missing set. Restart the router on the same directory and port while the returning owner is stopped. Verify routed reads before restoring that owner with its original quota.
4. Wait for the restarted repair worker to complete all 17 obligations. Verify every byte of all 19 acknowledged objects through the router and directly on each owner. Require a complete scrub page with three verified copies per digest and no findings. Stop the router and check that the persisted repair queue is empty and placement and membership bytes are unchanged across the restart window.

The temporary object quota gives a reproducible interruption between repair completions. The fixture does not select a crash point inside an individual write or sync. The reads and scrubs share the same test phase, and the invocation does not measure request-level overlap or latency. The final scrub checks the live replica inventory. The direct ledger reads also cover any acknowledged blob that could have disappeared from all three inventories.

The test uses one private temporary directory and caps each child store at 8 MiB of logical payload. RPCs, child readiness, scrub commands, recovery waits and the complete exercise have deadlines. The subprocess supervisors retain the directory until children are reaped. The only shared test source is the existing native temporary-directory helper. The Rust process support from later commits is unnecessary on this base.

The test target compiled and passed Clippy for ARM64 Linux. A local macOS ARM64 compatibility run exercised the real router, owners and scrub CLI over loopback and used a scratch adaptation for the Linux-only repair-status socket. It observed one completion before restart and 17 after restart, with 19 exact copies on each owner. The Linux runtime check remains pending.
