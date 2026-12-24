# Chunk affinity and placement

Compare three placement policies on [synthetic build corpus v1](CDC_CORPUS.md) using the storage library's Gear split and SHA-256 identities. Give every workload 128 equally weighted full-object reads, one per distinct object. Each workload starts with empty groups. Count one copy of a chunk for each group that stores it, irrespective of repeated references within an object. Group counts are 1, 2, 4 and 8.

- **First byte.** Put all chunks of an object in the group selected by the first byte of its whole-object digest modulo group count. This models the [initial equal-group route](decisions/0007-sharded-mirrors.md).
- **Min chunk.** Find the lexicographically smallest full chunk digest in the object, then use its first byte modulo group count for the whole object. An empty object uses its whole-object digest.
- **Per chunk.** Route each chunk by its own first digest byte modulo group count. All copies of the same chunk map to one group. This gives the maximum reuse available from these fixed chunk boundaries in one deduplication domain.

## Policy and workload scope

The corpus and compiler experiments select the same minimum for a given nonempty chunk list. Both use the first byte of the whole-object digest for the baseline. They reduce the selected chunk digest differently.

| Experiment | Report policy | Group selection after choosing the minimum full digest | Group counts |
| --- | --- | --- | --- |
| [Synthetic corpus](../native/examples/affinity.rs) | `min-chunk` | First digest byte modulo the group count | 1, 2, 4, 8 |
| [Compiler artifacts](BUILD_REUSE.md) | `min_chunk_digest` | Full big-endian digest modulo eight, equivalent to its last byte modulo eight | 8, with a global one-group reference |

At eight groups, a minimum digest starting with `02` and ending with `05` goes to group 2 in the corpus and group 5 in the compiler experiment. Objects sharing the same minimum stay together in both models. Different minima can collide in different combinations, changing reuse and skew even on identical inputs. The corpus measures per-object payload fanout across 128 distinct synthetic objects per workload. The compiler experiment also counts groups across build pairs and across generations. Compare byte and skew results within each experiment using its recorded policy and inputs.

## Reproduce

Run from the repository root with the locked dependencies cached.

```sh
cargo test --offline --locked --release --no-default-features \
  --manifest-path native/Cargo.toml --example affinity
cargo run --offline --locked --release --no-default-features \
  --manifest-path native/Cargo.toml --example affinity
```

The executable prints group byte counts, total unique chunk payload across groups, maximum group bytes divided by mean group bytes, and mean, nearest-rank p95 and maximum payload fanout. A read touches each group containing at least one of its chunks once. It also reports the most-read stored chunk instance as the number of distinct objects that reference it in that group. Fanout covers payload groups and excludes catalog lookups. All sizes are logical bytes before replication. The model processes one workload at a time and keeps one object's bytes and a digest ledger whose entries scale with distinct placements.

## Results

Corpus v1 and the split implementation at base `747fbb6`, run on ARM64 macOS with Rust 1.101.0. Unique-byte and skew triples are in first-byte, min-chunk, per-chunk order. Both whole-object policies have mean, p95 and maximum payload fanout of 1 throughout this corpus.

| Workload | Groups | Unique payload bytes | Max/mean group bytes | Per-chunk fanout mean / p95 |
| --- | ---: | --- | --- | --- |
| Archive reorder | 1 | 57,281,217 / 57,281,217 / 57,281,217 | 1.000 / 1.000 / 1.000 | 1.000 / 1 |
| Archive reorder | 2 | 70,047,163 / 63,644,031 / 57,281,217 | 1.048 / 1.005 / 1.012 | 2.000 / 2 |
| Archive reorder | 4 | 86,598,503 / 68,472,272 / 57,281,217 | 1.022 / 1.319 / 1.099 | 3.805 / 4 |
| Archive reorder | 8 | 97,460,361 / 75,173,317 / 57,281,217 | 1.178 / 1.587 / 1.222 | 6.047 / 8 |
| Linked symbol edit | 1 | 37,722,391 / 37,722,391 / 37,722,391 | 1.000 / 1.000 / 1.000 | 1.000 / 1 |
| Linked symbol edit | 2 | 49,110,694 / 41,312,027 / 37,722,391 | 1.054 / 1.225 / 1.022 | 2.000 / 2 |
| Linked symbol edit | 4 | 66,244,642 / 43,458,956 / 37,722,391 | 1.192 / 1.245 / 1.027 | 3.836 / 4 |
| Linked symbol edit | 8 | 91,150,897 / 44,788,690 / 37,722,391 | 1.342 / 1.774 / 1.128 | 6.367 / 8 |
| Tiny unrelated | 1 | 52,536 / 52,536 / 52,536 | 1.000 / 1.000 / 1.000 | 1.000 / 1 |
| Tiny unrelated | 2 | 52,536 / 52,536 / 52,536 | 1.077 / 1.077 / 1.077 | 1.000 / 1 |
| Tiny unrelated | 4 | 52,536 / 52,536 / 52,536 | 1.209 / 1.209 / 1.209 | 1.000 / 1 |
| Tiny unrelated | 8 | 52,536 / 52,536 / 52,536 | 1.368 / 1.368 / 1.368 | 1.000 / 1 |
| Regenerated | 1 | 134,217,728 / 134,217,728 / 134,217,728 | 1.000 / 1.000 / 1.000 | 1.000 / 1 |
| Regenerated | 2 | 134,217,728 / 134,217,728 / 134,217,728 | 1.031 / 1.109 / 1.013 | 2.000 / 2 |
| Regenerated | 4 | 134,217,728 / 134,217,728 / 134,217,728 | 1.188 / 1.250 / 1.086 | 3.922 / 4 |
| Regenerated | 8 | 134,217,728 / 134,217,728 / 134,217,728 | 1.438 / 1.500 / 1.200 | 6.656 / 8 |

At eight groups, min-chunk cuts archive payload by 22.9% and linked-image payload by 50.9%. The largest archive group grows from 14,352,360 to 14,915,991 bytes even though total payload falls. For both workloads, the busiest stored chunk instance goes from four dependent objects under first-byte to eight under min-chunk and per-chunk. Co-locating common chunks can concentrate reads, and a frequently requested object can amplify that effect. The uniform read sample measures reference concentration. Evaluate actual request frequencies and per-group byte and concurrency limits before relying on it to size a cluster.

## Placement metadata

These totals model the raw fields of a shared routing catalog beyond the existing per-owner metadata. First-byte needs zero added catalog bytes at every group count. A single group needs no shared placement metadata for any policy.

| Workload | Ordered references | Min-chunk bytes at 2/4/8 groups | Per-chunk bytes at 2/4/8 groups |
| --- | ---: | ---: | ---: |
| Archive reorder | 1,393 | 5,248 | 55,780 |
| Linked symbol edit | 1,552 | 5,248 | 61,504 |
| Tiny unrelated | 128 | 5,248 | 10,240 |
| Regenerated | 1,795 | 5,248 | 70,252 |

A min-chunk record charges 32 bytes for the whole digest, eight for its size and one for its group. A reader holding a whole-object digest cannot derive the minimum chunk digest before locating the object. A catalog would resolve that dependency and publish the route only after the payload is durable. A per-chunk catalog record charges 32 bytes for the whole digest, eight for its length, four for the number of references, and 36 per ordered reference for its chunk digest and length. Repeated references consume manifest space even when they reuse payload. A per-chunk reader needs that manifest to find, order and verify the chunks.

These estimates exclude database overhead, replication, placement generations, index maintenance and lookup latency. Moving groups would require versioned routing, crash-safe publication and recovery, and fencing before reclaiming old copies. The model covers fixed equal groups and synthetic inputs. Measure catalog traffic, lookup latency, hot-object skew and recovery under workload before changing production [placement](ARCHITECTURE.md#static-cluster-mode).
