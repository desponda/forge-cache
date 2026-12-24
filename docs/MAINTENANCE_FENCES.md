# Maintenance lock verification

From the repository root on Linux with Node 24, use the locked dependencies and build the native service.

```sh
npm ci --ignore-scripts
cargo build --locked --release --manifest-path native/service/Cargo.toml
node scripts/native-maintenance-fences.mjs native/service/target/release/forge-service
```

The fixture uses private temporary directories, loopback listeners, two small blobs linked by an action result, and a disposable tail blob. Child startup, exit and cleanup waits have deadlines. Maintenance commands have a 15-second timeout and each gRPC call has a five-second deadline.

1. With the first owner online, overlap a retaining-owner startup on its directory, an offline eviction of its tail blob, and a byte-checked read. Both competitors must report lock contention and the payload file must match byte for byte. After the first owner exits successfully on SIGTERM, the same eviction must remove the tail and leave both original blobs intact.
2. Keep the router live with all three owners stopped. A read-only growth plan can still inspect the committed placement. A second router and offline growth must fail to acquire the action store, and owner mode must reject the action directory. After SIGKILL releases the router, reopen just one source on its original port. The same growth must now fail at the owner fence. Both refusals must leave the committed placement, membership, and all old payload files unchanged, with empty destination directories.
3. Kill the remaining source and race two identical growth commands. Exactly one must commit generation 2. The contender may lose the placement lock or observe the already-expanded topology and reject the stale input. The final topology must have two equal-weight triples with 32,768 buckets each. Independent vectors assign `anchor` to the original shard and `portable` to the new shard. Compare old and new segments byte for byte, reopen every owner and the router on their original or reserved ports, and verify direct and routed reads and the stored action result. The evicted tail must remain absent.

This covers local process ownership, refusal before mutation, and lock release after graceful exit and process loss. See [cluster verification](VERIFICATION.md#sharded-mirrors) for replacement and corruption checks, and [historical reclamation](RECLAIM.md) for interrupted removal. Power-loss durability and behavior on shared or network filesystems remain outside this fixture.
