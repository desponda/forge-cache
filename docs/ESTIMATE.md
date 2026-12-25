# Estimate growth from a live cluster

`estimate-growth` previews the logical transfer for adding one three-owner group at a chosen weight. It queries storage inventories on trusted loopback from the router host. It can run while the router serves traffic. Enable `FORGE_PREFILL_SOURCE=1` on the three standard owners of each source group you want to measure. This requires restarting those owners. Use a committed, enrolled action directory. [Plan-growth](VERIFICATION.md#weighted-growth) reports bucket weights without reading inventories.

```sh
forge-service estimate-growth "$ACTION_DIR" 2 0 32 start
```

The arguments following the action directory are the new group's weight (1–256), the existing zero-based source group, the maximum merged rows to visit (1–128), and a cursor. Pass `start` for the first page. After each successful call, pass its `next_cursor` back with the same action directory, weight and source group. The row limit can change between calls. Stop at `done`. Repeat from `start` for each source group. Growth supports at most eight groups, including the proposed group.

## Reading the JSON

Each successful call prints one schema-version-1 JSON object. The `inventory` field is `live`. `generation`, `weight` and `group` identify the committed placement and the proposed weight used for the estimate. Every counter describes this page.

| Field | Meaning |
| --- | --- |
| `scanned_rows` | Distinct digests visited from the union of the three source inventories. A digest present on one member or all three consumes one row. |
| `historical_rows` | Visited digests formerly assigned to this group. They advance the cursor and contribute zero logical bytes to the estimate. |
| `current`, `moving`, `retained` | Each contains `rows` and `logical_bytes`. `current` is the sum of `moving` and `retained`. The proposed placement sends `moving` to the new group and keeps `retained` here. |
| `destination_copies`, `three_copy_logical_bytes` | The destination has three owners. This volume is `moving.logical_bytes` multiplied by three. |
| `next_cursor` | An opaque exclusive continuation tied to the ordered member identities, placement generation, proposed weight and source group. |

Sum `moving.rows` and `moving.logical_bytes` across successful pages and source groups to estimate the one-copy movement. Sum `three_copy_logical_bytes` for the logical volume at all three destinations. These totals count whole objects by digest. Chunk deduplication, staged copies, index growth, physical space, device writes, network overhead and migration duration require separate measurements.

## Bounds and recovery

The command holds a shared placement lock through one merged page. It requests one inventory page of up to 128 metadata entries from each of the three pinned owners, in parallel with a five-second timeout per request. It reads committed membership and manifest metadata and leaves payload storage untouched. All three owners must respond. A failed page exits nonzero without emitting a partial estimate. Unavailable, busy or substituted owners, conflicting sizes and rows assigned to neither the current nor any historical placement for this source group are errors. After a transient owner failure, retry the same cursor. After a membership or placement change, restart all group walks from `start` and recompute the totals. Cursor checksums detect mistakes and belong to this trusted loopback workflow.

Each owner supplies its own live revision. The result can omit inserts behind the cursor or include objects removed later. A quiet, consistent inventory permits exact logical counting for the observed manifests. Under traffic, sums reflect the manifests observed across the walk and eventual copy cost can be higher or lower. Payload verification and authoritative reconciliation remain part of [stopped growth](VERIFICATION.md#weighted-growth).

## Verify on Linux

Run from the repository root on Linux with the locked dependencies cached.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin=forge-service frontend::cluster::estimate::tests
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test owner_capacity live_union_estimate_matches_stopped_growth_and_historical_paging
```

The fixture compares paged totals against an independently sorted placement and digest ledger. It seeds overlapping and partial mirror inventories, verifies that estimating leaves those copies unchanged, and compares moving counts and bytes with stopped growth. It also checks direct reads after cutover, historical-only pages, empty pages, changed weights and groups, stale and altered cursors, and unavailable or mismatched owners.
