# Maintenance lock verification

From the repository root on Linux with the locked Cargo dependencies cached, build the native service and verifier.

```sh
cargo build --offline --locked --manifest-path native/service/Cargo.toml --bin=forge-service --example forge-verify
native/service/target/debug/examples/forge-verify native-maintenance-fences native/service/target/debug/forge-service
```

The fixture uses private temporary directories, loopback listeners, two small blobs linked by an action result, and a disposable tail blob. Child startup, exit and cleanup waits have deadlines. Maintenance commands have a 15-second timeout and each gRPC call has a five-second deadline. Captured contenders inherit the worker’s process group and share its fixture deadline, so interrupting the watchdog also stops in-flight maintenance commands.

1. With the first owner online, overlap a retaining-owner startup on its directory, an offline eviction of its tail blob, and a byte-checked read. Both competitors must report lock contention and the payload file must match byte for byte. After the first owner exits successfully on SIGTERM, the same eviction must remove the tail and leave both original blobs intact.
2. Keep the router live with all three owners stopped. A read-only growth plan can still inspect the committed placement. A second router and offline growth must fail to acquire the action store, and owner mode must reject the action directory. After SIGKILL releases the router, reopen just one source on its original port. The same growth must now fail at the owner fence. Both refusals must leave the committed placement, membership, and all old payload files unchanged, with empty destination directories.
3. Kill the remaining source and race two identical growth commands. Exactly one must commit generation 2. The contender may lose the placement lock or observe the already-expanded topology and reject the stale input. The final topology must have two equal-weight triples with 32,768 buckets each. Independent vectors assign `anchor` to the original shard and `portable` to the new shard. Compare old and new segments byte for byte, reopen every owner and the router on their original or reserved ports, and verify direct and routed reads and the stored action result. The evicted tail must remain absent.

This covers local process ownership, refusal before mutation, and lock release after graceful exit and process loss. See [cluster verification](VERIFICATION.md#sharded-mirrors) for replacement and corruption checks, and [historical reclamation](RECLAIM.md) for interrupted removal. Power-loss durability and behavior on shared or network filesystems remain outside this fixture.

## Closed report output after publication

Run the closed-report case from the repository root on Linux with the locked dependencies cached. [Rust cluster fixture](../native/service/tests/cluster_contract/README.md)

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test cluster_contract closed_reports_release_locks_and_keep_published_generations
```

The fixture fills a local Unix stream socket while its peer stays open and unread. It uses the full socket as stdout for `grow`, `finish-growth`, and `rebuild`. While each command waits to write its report, a reclaim preview must acquire the placement, action and owner locks and report the newly committed generation. Closing the peer forces a broken-pipe error. The child must exit with code 1 and identify the committed generation and `inspect-cluster` in its diagnostic. The fixture inspects the generation, reopens the enrolled directories, and checks exact replica and routed bytes and the stored action results. It also checks broken-pipe failures from `inspect-cluster` and `plan-growth`. The same test target checks ordinary reports separately.

Offline growth and replacement finish publication and release the placement, action and owner locks before reporting. Inspection and planning release the shared placement lock before writing their bounded reports. A slow reader can delay command exit after those locks become available. Treat a post-publication report failure as a committed membership change. Preserve the directories and run `inspect-cluster` before restarting or repeating work. The output fixture exercises an error after successful publication. It does not exercise an uncertain membership sync or power loss.
