# Plan growth with bounded inventory pages

Use the [live growth estimator](ESTIMATE.md) to size the incoming three-owner group on a committed layout. Pass `plan:start` as the initial cursor for a planning walk.

```sh
forge-service estimate-growth "$ACTION_DIR" 2 0 128 plan:start
```

Pass each returned `next_cursor` verbatim until `done`. Planning continuations carry a `plan:` prefix. Repeat the walk for each current source group using the same weight and membership generation. The ordinary `start` cursor selects the original version-1 report. Planning keeps those fields and adds a `planning` object.

Each invocation reads at most one merged page of 128 distinct digests from one trusted, identity-pinned source triple. A digest present on several mirrors contributes one row. Historical rows can advance the cursor and contribute no planned bytes. A failed page emits no estimate. Retry transient failures at the same cursor and discard the entire combined estimate if membership changes.

## Read the planning fields

| Field | Meaning |
| --- | --- |
| `planning.source_groups` | Source groups in zero-based group order. Existing and moving bucket counts describe the complete current and proposed placement maps. `page_moving` contains the selected source's moving rows and bytes from this page. Other groups have `null` because this command did not read their inventories. |
| `planning.destination.group` and `copies` | The appended group and its three owners. |
| `worst_case_payload_bytes_per_owner` and `worst_case_payload_bytes_all_replicas` | Sum of the observed moving object lengths for one owner and all three owners. This budget assumes a full write of each observed object on every destination, with zero credit for deduplication or staged data. |
| `at_object_limit_payload_bytes_per_owner` and `at_object_limit_payload_bytes_all_replicas` | The moving row count times the 16 MiB object limit for one owner and all replicas. This is a size-limit ceiling at the observed row count. A full 128-row moving page can contribute at most 2 GiB per owner and 6 GiB across the triple. |
| `moving_bucket_fraction_ppm` | Fraction of a source group's current placement buckets assigned to the appended group. This layout measure repeats across pages. |
| `planning.skew` | The moving row and byte fractions among current rows on the selected page, and the largest moving object in bytes. Fractions are truncated parts per million and are `null` without a denominator. |

Sum the moving rows and bytes once per successful page and group using checked integer arithmetic. Sum the owned bytes and moving bytes before computing each source's byte fraction. Compare that ratio with the source's bucket fraction to spot skew from unequal object sizes or concentrated digests. Use the largest observed contribution to choose where to test source scan and copy pressure. Keep the bucket counts once per layout. They describe the same map on every page. The live union does not identify a physical replica that will serve each copy.

## Set headroom on each destination

Use the summed one-owner worst-case payload as the observed copy budget for **each** destination owner. Use the all-replicas sum to estimate combined payload across the triple. Original copies and prefill can coexist through publication, so include observed or planned staging in peak footprint calculations. Deduct staged bytes from future work only when reconciliation can verify their presence at the corresponding owner.

Check the owner byte quota, object and part quotas, and available filesystem bytes separately. Leave room for measured index and journal growth, maintenance scratch, writes during catch-up, and the required free-space reserve. Include the router's action index on its own volume budget. The [sizing guide](SIZING.md#byte-quota-and-pvc-overhead) explains logical caps and PVC overhead. The [owner reserve](SPACE.md) samples free space before writes. Check available space on the mounted target filesystems because a sampled brake reserves no blocks.

The size-limit ceiling covers the sampled moving row count. Live inventory revisions can miss later inserts or include objects that disappear. Physical overhead, contention and cutover duration require separate measurement. Use [stopped growth](VERIFICATION.md#weighted-growth) for authoritative reconciliation. Keep the [production recovery and scale gates](PRODUCTION.md#evidence-required-before-release) open until they have evidence from the intended deployment.

## Verify on Linux

Use the locked dependencies already cached locally.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin=forge-service frontend::cluster::estimate::tests
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test owner_capacity live_union_estimate_matches_stopped_growth_and_historical_paging
```

The Rust tests pin the ordinary JSON report and cover ordered source breakdowns, unequal row and byte fractions, empty samples, cursor continuation, overflow refusal and the full-page replica limit. The [Rust wire fixture](OWNER_CAPACITY_TESTS.md) compares the ordinary estimate with an independent digest ledger and stopped growth.
