# Whole-object shard reuse oracle

`native/examples/placement_reuse.rs` models payload bytes only. It assigns each complete blob to one shard using the first byte of the blob SHA-256 modulo the number of groups. The owners independently split blobs into CDC chunks and deduplicate by chunk digest inside each shard. Every shard has three replicas. This oracle independently reconstructs the fixture and placement accounting in [`native/tests/placement_oracle.rs`](../native/tests/placement_oracle.rs), then checks the exact fixed totals below.

The base object is 8 MiB from the fixture's fixed LCG seed and splits into 99 chunks. In the prefix case, each later object is that same base preceded by its version byte. In the unrelated case, each later object is 8 MiB of SHA-256-derived bytes keyed by version and counter. `whole` is the sum of object sizes. `payload` is one stored copy of each distinct chunk in every shard that contains it. `replica bytes` multiplies that payload by three.

| Case | Versions | Whole bytes | Groups | Payload bytes | Three-replica bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Prefix | 2 | 16,777,217 | 1 | 8,530,137 | 25,590,411 |
| Prefix | 2 | 16,777,217 | 2 | 16,777,217 | 50,331,651 |
| Prefix | 2 | 16,777,217 | 4 | 16,777,217 | 50,331,651 |
| Prefix | 2 | 16,777,217 | 8 | 16,777,217 | 50,331,651 |
| Prefix | 32 | 268,435,487 | 1 | 12,776,007 | 38,328,021 |
| Prefix | 32 | 268,435,487 | 2 | 21,023,087 | 63,069,261 |
| Prefix | 32 | 268,435,487 | 4 | 37,517,247 | 112,551,741 |
| Prefix | 32 | 268,435,487 | 8 | 70,505,567 | 211,516,701 |
| Unrelated | 2 | 16,777,216 | 1, 2, 4, 8 | 16,777,216 each | 50,331,648 each |
| Unrelated | 32 | 268,435,456 | 1, 2, 4, 8 | 268,435,456 each | 805,306,368 each |

## Analytic bounds

Let `U` be the bytes in globally unique chunk digests, `W` the total input object bytes, `V` the number of distinct objects, and `P_G` the one-copy payload stored across `G` shards. A chunk of size `s` used by objects placed in `d` distinct shards contributes `d*s` to `P_G`. Therefore:

```text
U <= P_G <= min(G, V) * U
P_G <= W
replica_bytes_G = 3 * P_G
0 <= P_G - U <= min(G - 1, V - 1) * U
P_G - U <= W - U
```

`P_G - U` is the chunk payload duplicated solely because versions containing a shared chunk landed in different shards. Powers of two form nested partitions under this modulo rule, so the measured payload is nondecreasing from 1 to 2 to 4 to 8 groups. For the unrelated fixture, `U = W`, so all four group counts store exactly the input payload. For 32 prefix versions, shard duplication adds 8,247,080, 24,741,240, and 57,729,560 payload bytes at 2, 4, and 8 groups over the one-group baseline.

## Scope

The Rust oracle uses the repository CDC splitter and SHA-256 identities, but keeps an independent map keyed by `(group, chunk digest)` and compares against fixed expected totals. It validates this fixture and placement calculation; it does not validate CDC boundary correctness independently. The model excludes metadata, index size, filesystem allocation, cache effects, reclamation, device writes, workload frequency, and skew beyond these fixed objects. Three-replica byte counts are arithmetic from payload totals, not measured writes. These results do not predict production savings or capacity.

Run the focused oracle offline with:

```sh
cargo test --offline --locked --no-default-features --manifest-path native/Cargo.toml --test placement_oracle
```
