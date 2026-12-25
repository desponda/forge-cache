# Weighted growth and synthetic skew

Run this Rust fixture on Linux from the repository root. It exercises `plan-growth`, `grow` and `inspect-cluster` using private disposable stores under `TMPDIR`. All owner and router traffic stays on loopback.

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml --bin forge-service --example growth-replay
native/service/target/release/examples/growth-replay plan native/service/target/release/forge-service
```

## Placement and workload

The two layouts start with two and four weight-one groups. The two-group layout appends weights 1, 7 and 2 in that order. The four-group layout appends 5, 5 and 23. The first append tests the 21,846/21,845/21,845 tie. Repeating weight 5 checks equal priorities after a heterogeneous layout already exists. The oracle awards all 65,536 buckets from zero through exact highest averages, breaking ties by the earlier group. It reconstructs each append by fully sorting the prior group's SplitMix64 ranks and sending only released buckets to the new group.

At each of four generations, including the original layout, the router receives 24 distinct objects for each profile and each of three seed panels. Each trajectory therefore has 144 new objects per generation and 576 total objects representing 5,677,056 unique logical bytes. SHAKE256 expands the UTF-8 label `forge-growth-shape-v1/<initial groups>/<generation>/<profile>/<seed>/<index>/<nonce>` to the object's length. SHA-256 over the resulting bytes supplies the CAS key. Seeds are 0, 1 and 2. Object indices start at zero.

| Profile | Exact workload per seed panel and generation |
| --- | --- |
| `uniform` | Cycle through 1, 4 and 16 KiB. Accept nonce 0 for every object. Each key contributes one modeled read unit. |
| `prefix` | Every fourth object is 1 KiB with nonce 0 and one modeled read unit. The other 18 objects are 16 KiB and each contributes 32 read units. For these objects, choose the first nonce from 0 through 255 for which the little-endian digest bucket modulo eight equals three times the seed. |

Each plan must report the oracle's proposed weights, incoming bucket count and releases per source group. Inspection checks the committed generation, port order, weights and bucket counts. After each append, the membership checksum must agree with the independently reconstructed tables for every generation, including the full assignment of all 65,536 buckets. The fixture compares the stopped command's scan, moved-object and logical-byte counters with the ledger, including objects that move again. After each restart, fresh writes exercise current routing. The router and all owners must return the exact expected bytes. Each owner must miss every fixture key never assigned to that group.

## Model expectations

These totals come from the deterministic input and oracle. A successful Linux run checks them against the native commands and payload reads.

| Original groups | Appended weight | Buckets on incoming group | Moving objects | Logical bytes per destination |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 1 | 21,845 | 46 | 446,464 |
| 2 | 7 | 45,877 | 209 | 2,094,080 |
| 2 | 2 | 10,923 | 75 | 743,424 |
| 4 | 5 | 36,409 | 80 | 816,128 |
| 4 | 5 | 23,406 | 106 | 1,085,440 |
| 4 | 23 | 40,740 | 289 | 2,692,096 |

## Interpreting the output

One `native-growth-shape-v1` JSON row reports both layouts. Each group lists its three `ownerPorts`, `currentPerOwner` for current assignments and `residentPerOwner` including historical copies. All three owners in a group must match both logical counts. `modeledGroupReadUnits` describes demand at the group boundary. The test sends verification reads and does not benchmark demand or per-owner read distribution. Use the same replay driver and mode for both owner revisions when comparing results.

`growth` reports the exact movement from the input inventory and the three-copy logical byte volume. `growth.inputPanels` describe the workload before that append. Each generation's `panels` describe the inventory after its new writes. The minimum and maximum of the three seed panels show sensitivity to digest assignment and the selected hot prefixes. They are finite workload ranges with no statistical coverage claim. For example, the final prefix panel with two original groups puts 46.1–70.6% of its logical bytes on its largest group, compared with 55.2–60.0% across the uniform panels. The largest group has 58.3% of the buckets.

The largest fixture has 21 owners and one router. Each store uses a 32 MiB payload limit, a 2,048-object limit and a 4,096-part limit. Each fixture adds three groups while stopped and preserves historical copies. Logical byte counts do not account for chunk reuse, index and filesystem overhead, or device writes. Hot prefixes and modeled read weights exercise a fixed skew. Real key distributions, contention, storage headroom and physical migration costs require separate measurements.
