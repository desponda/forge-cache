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

Run from the repository root on Linux.

    cargo test --offline --locked --manifest-path native/service/Cargo.toml --bin=forge-service reclaim
    cargo test --offline --locked --manifest-path native/service/Cargo.toml --test reclaim_lifecycle batch::

Run the [one-page fixture](RECLAIM.md#verify-the-fixture) for its separate
process-loss and corruption checks. The previous batch driver is available in
Git at `cb86176:scripts/native-reclaim-batch.mjs`.

The batch fixture grows a 130-object source into a weighted six-owner cluster. It puts ten moving objects on the first 128-row page and two on the next page. It checks page and victim budgets, cursor compatibility, held locks and the audit count. It removes the last victim's third current copy to force an error after earlier deletions on both pages, restores the missing copy and retries from the original cursor. It verifies exact bytes at each owner, an action spanning both placements, stable membership and unchanged source segments. The fixture closes stdout for both apply commands and verifies that retry guidance is emitted and both commits survive. The Rust test reopens every cluster lock while output is blocked. The one-page debug fixture checks process loss by using a test-only checkpoint file and pausing after a durable removal. These single-host checks leave Linux storage-class timing, power-loss recovery and other [production gates](PRODUCTION.md) open.

## Compare batch and one-page cost

Use the release executable on the intended filesystem. The default runs one small-object pair. The optional pair count accepts 1 through 4, and the profile can be `small` or `shared`.

    cargo build --locked --release --manifest-path native/service/Cargo.toml \
      --bin forge-service --example reclaim-replay
    service=native/service/target/release/forge-service
    native/service/target/release/examples/reclaim-replay batch "$service" 4 small > reclaim-batch-small.jsonl
    native/service/target/release/examples/reclaim-replay batch "$service" 4 shared > reclaim-batch-shared.jsonl

Use one Rust driver build across measurements. Treat earlier JavaScript timings as historical because the client and process supervision changed.

The two profiles preserve the synthetic input objects from the reclaim cost harness at `fefe543`. Each arm starts with fresh private stores and the same weighted 1:2 growth, action output closure, quotas, and seeded segment layout. The small source has 256 objects of 4 KiB. The shared source has 40 objects of 528,384 bytes with two references per object to the same 256 KiB chunk. Both have 16 historical manifests, split between an interior run and a tail run. Each arm reclaims one old owner. One-page apply uses eight victims per command. Batch apply uses limits of 64 victims and 16 pages so each complete workload fits in one exclusive open. The order alternates each pair, with only one cluster active at a time.

A checked preview obtains the cursor scope outside the measurements. Before each apply pass, the harness measures a command with no rows and then a scan across the same retained suffix for both arms. The controls perform zero replica reads, source audits and victim commits. The small suffix crosses the 128-row page boundary and shows the elapsed cost of an extra command and store open while visiting the same rows. The shared suffix fits one page and gives a one-command comparison. The actual apply comparison includes the saved opens, the saved audit, and the effect of different transaction and cache lifetimes. The scan control helps interpret that difference without attributing the remaining wall time to one component. All commands see warm caches.

The driver checks exact victim order and cursors, exact inventories on every owner before and after maintenance, positive and negative payload reads at each restarted owner, and the routed action files, stdout dependency, and exit code. It checks that apply preserves the entire source segment and that membership and placement files stay byte-for-byte identical. Both arms must recover 65,536 bytes of segment length through separate trim and compaction and return identical verified evidence. In the shared profile, the surviving references still keep the common 256 KiB chunk.

Output is one JSONL object per completed pair with the binary hash, host metadata, invocation timings, scan controls, source audits, and verified inventory. The legacy command's audit count is inferred from its nonempty victim invocations. The batch command reports its count and the driver checks it. Modeled audit bytes use the number of remaining source objects and their logical size. They exclude target verification, per-victim rereads, and device I/O. Segment and index file lengths and allocated blocks are sampled before apply, after apply, after trim, and after compaction. Compare both files when assessing reclaimed allocation. The byte counts do not measure device writes or guarantee immediately reusable volume space.

### Linux observations

The release build at `3a52af2` ran on Linux ARM64 7.3.9 with four virtual CPUs, 4 GB RAM, tmpfs and Node 24.24.0. With two alternating pairs per profile, summed apply child times in milliseconds were as follows.

| Workload | One page | Batch | Source audits saved per pass |
| --- | --- | --- | --- |
| Small | 60.12, 59.71 | 19.25, 18.74 | 1 |
| Shared | 307.46, 299.25 | 213.79, 211.46 | 1 |

The scan control saved 10.7–10.8 ms on small objects and cost 0.37–0.64 ms more on shared objects. The small batch used three fewer apply invocations and the shared batch used two fewer. Both checked inventories and actions after recovery. Treat these two pairs as a functional comparison. Measure exclusive lock duration on the target persistent volume before choosing production batch limits.
