# Batch historical shard reclamation

Use `reclaim-batch` to retire historical copies from several consecutive inventory pages during one offline invocation. It uses the same placement and owner checks as [one-page reclamation](RECLAIM.md) and keeps the exclusive locks and source ownership audit across pages. This amortizes store opens and full source scans. The one-page command retains its existing limits and output.

## Run

Inspect the current membership, stop the router and every owner, and use their original directories and quota configuration. Keep other maintenance commands stopped. Supply the action directory, exact generation, source port, maximum victims, maximum pages, input cursor and every current owner directory in membership order.

    service=native/service/target/release/forge-service
    "$service" inspect-cluster "$ACTION_DIR"
    "$service" reclaim-batch preview "$ACTION_DIR" 2 9101 64 4 start \
      "$DIR_9101" "$DIR_9102" "$DIR_9103" "$DIR_9201" "$DIR_9202" "$DIR_9203"

Run again with `apply` and the same input cursor after reviewing the preview. Apply rechecks every victim. Save the successful apply's `next_cursor` for the next invocation. End at `next_cursor=done`. Batch and one-page cursors are interchangeable for the same source and membership generation. Preview alone does not advance an apply pass.

## Limits and accounting

Each invocation accepts 1 through 64 victims in total and 1 through 16 pages of up to 128 CAS rows each. It stops at the first exhausted limit or end of inventory. A page can contain zero victims, and a page with many historical copies can use the entire victim budget. The command retains at most 64 selected entries and at most one inventory page at a time. Each selected digest must have three independently verified copies with the same size and content at its current placement. The source ownership audit runs before the first retirement, then each durable commit updates the verified reference counts.

The summary reports visited rows, victim count, logical bytes, pages and `source_audits`. The audit count is zero for a scan without victims and one for a successful invocation with victims. Logical bytes are the summed object sizes and can include shared chunks. The payload segment stays intact. Use the separate audited trim or compaction commands to recover physical space.

The limits bound rows and victims. The existing full audit can still read up to 64 GiB of logical source data under its 262,144-reference limit and the 256 KiB maximum chunk size. At the 16 MiB object limit, current replica verification can read up to 3 GiB of logical object data, plus up to 1 GiB of selected source rereads during apply. The placement, action and owner locks span this work. Choose a page and victim budget that fits the maintenance window, and reserve space for redb commits. Device traffic, index space and elapsed time depend on the actual stores and filesystem.

## Recover from a partial invocation

Each apply removal has its own durable index transaction. If apply fails or stops, its earlier removals can survive. A failed invocation provides no new cursor. Resolve the cause and retry from the cursor passed to the failed command. Opening the stores again recovers the index and rebuilds the ownership audit before another removal. Already retired manifests are absent and the retry verifies the current triple for every remaining candidate. If membership changed, inspect it and begin with a fresh cursor. Missing or corrupt current copies require separate recovery.

Both commands report only after releasing the placement, action and owner locks. Progress is limited to the final report of up to eight victim lines for one-page reclaim or 64 for batch, followed by one summary. A slow output reader can delay process exit after the locks are available. If output fails, apply reports the number of already committed removals to stderr when possible and exits with an error. Use the next cursor only after a complete summary and a successful exit. Otherwise retry from the input cursor. A preview can be repeated without changes to the stores.

## Verify the fixture

Run from the repository root on Linux with Node 24 and Rust 1.89 or newer.

    npm ci --ignore-scripts
    cargo test --locked --manifest-path native/service/Cargo.toml reclaim
    cargo build --locked --manifest-path native/service/Cargo.toml
    node scripts/native-reclaim-batch.mjs native/service/target/debug/forge-service
    node scripts/native-reclaim.mjs native/service/target/debug/forge-service

The batch fixture grows a 130-object source into a weighted six-owner cluster. It puts ten moving objects on the first 128-row page and two on the next page. It checks page and victim budgets, cursor compatibility, held locks and the audit count. It removes the last victim's third current copy to force an error after earlier deletions on both pages, restores the missing copy and retries from the original cursor. It verifies exact bytes at each owner, an action spanning both placements, stable membership and unchanged source segments. The fixture closes stdout for both apply commands and verifies that retry guidance is emitted and both commits survive. The Rust test reopens every cluster lock while output is blocked. The one-page debug fixture checks process loss by using a test-only checkpoint file and pausing after a durable removal. These single-host checks leave Linux storage-class timing, power-loss recovery and other [production gates](PRODUCTION.md) open.

## Compare batch and one-page cost

Use the release executable on the intended filesystem. The default runs one small-object pair. The optional pair count accepts 1 through 4, and the profile can be `small` or `shared`.

    cargo build --locked --release --manifest-path native/service/Cargo.toml
    service=native/service/target/release/forge-service
    node scripts/native-reclaim-batch-load.mjs "$service" 4 small > reclaim-batch-small.jsonl
    node scripts/native-reclaim-batch-load.mjs "$service" 4 shared > reclaim-batch-shared.jsonl

The two profiles preserve the synthetic input objects from the reclaim cost harness at `fefe543`. Each arm starts with fresh private stores and the same weighted 1:2 growth, action output closure, quotas, and seeded segment layout. The small source has 256 objects of 4 KiB. The shared source has 40 objects of 528,384 bytes with two references per object to the same 256 KiB chunk. Both have 16 historical manifests, split between an interior run and a tail run. Each arm reclaims one old owner. One-page apply uses eight victims per command. Batch apply uses limits of 64 victims and 16 pages so each complete workload fits in one exclusive open. The order alternates each pair, with only one cluster active at a time.

A checked preview obtains the cursor scope outside the measurements. Before each apply pass, the harness measures a command with no rows and then a scan across the same retained suffix for both arms. The controls perform zero replica reads, source audits and victim commits. The small suffix crosses the 128-row page boundary and shows the elapsed cost of an extra command and store open while visiting the same rows. The shared suffix fits one page and gives a one-command comparison. The actual apply comparison includes the saved opens, the saved audit, and the effect of different transaction and cache lifetimes. The scan control helps interpret that difference without attributing the remaining wall time to one component. All commands see warm caches.

The script checks exact victim order and cursors, exact inventories on every owner before and after maintenance, positive and negative payload reads at each restarted owner, and the routed action files, stdout dependency, and exit code. It checks that apply preserves the entire source segment and that membership and placement files stay byte-for-byte identical. Both arms must recover 65,536 bytes of segment length through separate trim and compaction and return identical verified evidence. In the shared profile, the surviving references still keep the common 256 KiB chunk.

Output is one JSONL object per completed pair with the binary hash, host metadata, invocation timings, scan controls, source audits, and verified inventory. The legacy command's audit count is inferred from its nonempty victim invocations. The batch command reports its count and the driver checks it. Modeled audit bytes use the number of remaining source objects and their logical size. They exclude target verification, per-victim rereads, and device I/O. Segment and index file lengths and allocated blocks are sampled before apply, after apply, after trim, and after compaction. Compare both files when assessing reclaimed allocation. The byte counts do not measure device writes or guarantee immediately reusable volume space.

### Local paired results

Four pairs per profile used a temporary macOS release build of `f874fce` with the Unix segment module enabled. The host was an Apple M6 with 12 visible CPUs, 24 GiB RAM, APFS and Node 24.24.0. Times below are summed child wall time in milliseconds, shown as median and range across the four pairs.

| Profile | One-page apply | Batch apply | One-page scan control | Batch scan control |
| --- | ---: | ---: | ---: | ---: |
| Small | 552.4 (538.5–933.7) | 265.9 (235.0–344.0) | 200.7 (187.7–404.6) | 89.9 (87.1–91.7) |
| Shared | 726.7 (656.0–901.5) | 462.4 (431.6–1,111.3) | 118.6 (88.0–158.4) | 111.1 (84.2–142.7) |

The small control visited the same 185 rows in two inventory pages. It used two one-page invocations or one batch invocation, saving a paired median of 111.3 ms without replica verification, audits or removals. The small apply pass reduced four opens to one, processed two inventory pages in batch, and saved a paired median of 311.7 ms. The shared apply pass reduced three opens to one and processed one inventory page in batch. It saved a paired median of 209.9 ms, with a slowdown of 209.8 ms in one pair. Its one-row scan control fit one command in both arms. Both profiles cut source audits from two to one. Modeled source audit input fell from 2,064,384 to 1,048,576 bytes for small objects and from 38,043,648 to 21,135,360 bytes for shared objects.

All passes left the payload segment byte-for-byte intact during apply. Trim and compaction later shortened it by 65,536 bytes in each arm. The small index gained 655,360 allocated bytes after one-page apply and 524,288 after batch apply. Final combined source allocation grew by 548,864–589,824 bytes with one-page commands and by 458,752 bytes with batch. Both shared arms gained 1,052,672 allocated index bytes and ended with 987,136 extra allocated bytes across segment and index. Exact inventories and action results matched both arms and the previous workload verification. The allocation increases offset segment recovery on this host. Linux lock duration and index space reuse after further transactions still need measurement.
