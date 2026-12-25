# Offline reclamation cost

This paired benchmark compares a victim budget of one with a budget of eight under the [offline reclamation contract](RECLAIM.md). The hypothesis is that grouping victims amortizes the full source ownership audit while producing the same final inventory and payload segment length.

## Run

Build the Rust driver and Linux release binary. Run from the repository root. Set `TMPDIR` to a disposable directory on the filesystem under test.

    cargo build --locked --release --manifest-path native/service/Cargo.toml \
      --bin forge-service --example reclaim-replay
    native/service/target/release/examples/reclaim-replay single native/service/target/release/forge-service 4 > reclaim-cost.jsonl

Use the same driver build for both arms. Earlier JavaScript timings are historical because the process monitor and the client library changed.

The default is one pair. The optional argument accepts one to four pairs, with order 1 then 8 in odd pairs and 8 then 1 in even pairs. Each trial builds its own stores and performs weighted growth. Only one cluster runs at a time. Each owner has a 16 MiB payload quota, 1,024 object slots and 4,096 part slots. The fixture uses synthetic bytes and private loopback listeners, at most seven live service processes, bounded RPC and command deadlines, and fresh temporary directories. There is no cache flush between phases. Setup, reads for verification, the no-victim control, trim and compaction are outside the timed apply pass.

## Workload and checks

Start with one triple and append a triple of weight two. The placement vectors come from independently sorting all 65,536 SplitMix64 ranks for the append and retaining the lowest 21,845. Each 528,384-byte object has two references to the same 256 KiB chunk and one private 4 KiB chunk. The private chunk is a little-endian nonce followed by zeros. Seed eight moving objects, 24 retained objects and eight more moving objects in that order. This creates eight interior victims and eight at the segment tail after growth. The old triple starts with 40 objects per owner, and the new triple receives all 16 moving objects per owner.

Reclaim on one old owner. Both budgets must remove the same 16 historical digests and 8,454,144 logical bytes in ascending digest order. The shared chunk still has 48 references from the 24 retained objects on that owner. Apply removes exactly 65,536 indexed chunk bytes and preserves every byte of the original segment. Trim then shortens the segment by 32,768 bytes. One compaction moves 32,768 live bytes into the interior gap and shortens the segment by another 32,768 bytes. The final source segment is 360,448 bytes with no gap or unpublished tail. The other two old owners retain their 40 objects each and the three new owners retain their 16 each.

The fixture compares every exact inventory digest, size, part count and summary against the independently chosen objects, including the shared chunk count. It verifies every expected hit and miss by direct owner read after maintenance, reads all objects through the restarted router, and compares the exact action outputs, stdout dependency and exit code. It also checks that the membership and placement files are byte-for-byte identical after maintenance. Each pair must agree on starting and ending inventory evidence before it is printed.

## Read the evidence

Each JSONL row contains one completed pair, the executed order, binary SHA-256, runtime and filesystem identifiers, the workload, both trials and their measured difference. Keep the raw rows to show variance. Record CPU, memory, mount and storage details separately. Compare runs of the same workload version on matching hardware and configuration.

- `reclamation.childWallMs` sums elapsed child process times across apply invocations. It includes process startup, lock and index opens, current-replica checks, audits and commits. `wallMs` also includes the driver's page bookkeeping. `pages` shows individual timing, inspected rows, victims and the modeled source objects covered by each full audit.
- The implementation audits the entire remaining source once per nonempty victim page. Budget one makes 16 audits of 40 down through 25 objects. Budget eight makes two audits of 40 and 32 objects. That is 520 versus 72 object verifications and 274,759,680 versus 38,043,648 modeled logical source bytes. These counts apply to the implementation in the tested base. They exclude selected-object rereads, target verification, index reads, and device I/O. `noVictimControlMs` is a post-apply page opening the same stores and scanning the 24 survivors without an audit. Its timing gives context for fixed overhead. The difference between budgets measures combined amortization of audits and repeated command setup.
- `space` reports segment and index file lengths and allocated bytes at each phase, using filesystem block counts in 512-byte units. It includes the combined allocation delta for the measured owner. A negative allocation delta is a reduction in blocks charged to those files. These observations can vary with filesystem allocation and caching. Segment length recovered is independently checked against the CLI counters. Neither file lengths nor allocated block counts measure device writes or the exclusive blocks a filesystem can immediately reuse.
- `verified` contains exact owner inventories before apply and after compaction, the source inventory after apply, and the action checked after restart.

## Linux smoke result

One ARM64 Linux release pair at `3a680b7` on memory-backed storage took 1,355 ms across 17 child invocations at budget one and 297 ms across three invocations at budget eight. Both recovered 65,536 bytes of segment length. Combined allocated bytes for the source index and segment fell by 57,344 at budget one and grew by 995,328 at budget eight. Verify index allocation over repeated runs on a persistent device before choosing a budget. A shorter maintenance command can consume more space.

## Separate fixed command costs for small objects

Run the opt-in profile with the same binary. The default shared-chunk workload above remains unchanged.

    native/service/target/release/examples/reclaim-replay single native/service/target/release/forge-service 3 small > reclaim-small-cost.jsonl

The small profile seeds 256 distinct 4,096-byte objects per old owner, with 16 historical copies to remove. It uses the same 1:2 append, storage limits, interior and tail victim layout, trim and compaction checks, and post-restart verification. An independently ranked digest range contains the 16 moving keys and 64 retained keys. The remaining 176 retained keys sort after every moving key. This provides an all-retained suffix large enough to match any victim page without changing the source or its row count.

A verified untimed preview obtains the cursor scope. Immediately before each victim-bearing apply, the following commands use the same source directory and all the same locked stores at the same source revision.

| Command | Cursor | Verified work |
| --- | --- | --- |
| Empty apply | After the maximum possible digest | Opens stores and decodes zero rows |
| Visited-row control apply | Just before the last N retained keys | Decodes and visits N retained rows, where N is the actual victim page's visited count |
| Fetched-row control apply | Just before the last M retained keys | Decodes and visits M retained rows, where M is the actual victim page's decoded count |
| Preview | The real page cursor | Verifies replicas, audits ownership and selects the exact victims |
| Apply | The same real page cursor | Selects the same victims and commits their removal |

The CLI may decode up to 128 rows before stopping at its victim budget. Matching its visited and decoded counts requires separate controls on this workload. The terminal control may avoid a look-ahead probe and it visits more rows than apply when apply reaches its victim budget early. The fixture checks every summary and matches preview and apply candidates and continuation cursors. The returned inventories, actions, byte checks and placement files must still match across both budgets. No production code or timings inside the service are required.

The controls run in alternating order, followed by preview and apply. Repeated opens and verification can warm the filesystem cache. These are matched warm-run estimates. Empty apply includes command startup, configuration and placement validation, index and segment opens, an empty inventory check and process exit. Preview minus a scan control includes source audit, current-replica reads, per-victim ownership queries and output costs. Apply minus preview includes differences in mutation and read-path work, and any order effects. The deltas cannot isolate audit, fsync or process startup individually. Negative observations should be retained.

The small profile adds `controls` per victim-bearing page with raw `emptyMs`, `scanMs`, `fetchMs`, `fetchedRows`, `previewMs` and control order. The existing page `elapsedMs` is apply time. `reclamation.childWallMs` sums only apply and trailing scan invocations. In this profile `reclamation.wallMs` includes the interleaved controls and previews. The post-apply no-victim control reads the first 128 surviving rows. With the same number of victims and the two budgets, the modeled source audit performs 3,976 versus 504 object verifications, equivalent to 16,285,696 versus 2,064,384 logical input bytes. Interleaved previews perform their own audits outside those counts.
