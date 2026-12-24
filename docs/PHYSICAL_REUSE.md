# Physical placement reuse fixture

The fixture replays the prefix branch of [the placement reuse model](../native/examples/placement_reuse.rs) into the native Store. It uses the same deterministic 8 MiB payload and prepends one byte for each of the 31 subsequent versions. Each layout routes a whole object to one of 1, 2, 4 or 8 virtual owners using the equal-weight initial placement rule. A chunk can be reused within its owner directory.

## Reproduce on Linux

Run from the repository root using the Rust toolchain and cached Cargo dependencies.

```sh
cargo run --manifest-path native/Cargo.toml --release --locked --offline \
  --no-default-features --example placement_reuse
cargo run --manifest-path native/service/Cargo.toml --release --locked --offline \
  --example physical-reuse
```

The replay uses a disposable directory under the system temporary directory for each layout. Only one Store is open at a time. Per-owner limits come from the final model totals for segment bytes, manifests and parts, with a minimum of one for empty owners. The sum of apparent segment lengths is at most 70,505,567 bytes for a layout. Disk consumption also depends on filesystem allocation and the redb indexes. The fixture reuses one source buffer and reads one object at a time. Set `TMPDIR` to a private directory on the filesystem you want to measure. Temporary directories are removed on normal exit or unwinding. A forced kill can leave a `forge-cas-*` directory behind.

## Checks and output

At each checkpoint the fixture closes and reopens each owner. It checks every manifest's digest, logical size and part count, and compares every retrieved object byte for byte with the generated input. It compares the Store's manifest and part counts, unique chunk count and indexed chunk bytes against a per-owner map computed from the source payloads. The map and Store share the CDC splitter. Summed indexed bytes and segment apparent bytes must match the separate reference model.

| Versions | Whole-object bytes | 1 owner | 2 owners | 4 owners | 8 owners |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 16,777,217 | 8,530,137 | 16,777,217 | 16,777,217 | 16,777,217 |
| 32 | 268,435,487 | 12,776,007 | 21,023,087 | 37,517,247 | 70,505,567 |

The fixture emits JSON Lines. A row with `owner` is a zero-based owner observation, including empty owners. A row with `model_indexed_chunk_bytes` is a layout total for the given `owners` and `versions`. The output includes both checkpoints for each layout. `parts` counts manifest references and `unique_chunks` counts indexed chunks summed across owners. A chunk copied to several owners is counted once per owner.

The `segment` and `index` fields report file lengths and allocated bytes from filesystem metadata after each Store closes. Allocated bytes use the reported block count times 512 bytes, so sparse files can differ from their apparent lengths. Index bytes reflect redb overhead and allocation. Keep those separate from the segment reuse ratio. Allocation will vary by filesystem and does not measure device writes, reclamation or filesystem headroom.

The run covers a fixed prefix-edit trace before replication. It exercises Store admission and clean reopen through real files. Cluster routing, replication, placement growth, unrelated edits and crash recovery are outside this fixture.

## Local verification

The ARM64 Linux target passed the focused build and Clippy checks. A macOS ARM64 compatibility run enabled the storage crate's Unix segment implementation through a compiler wrapper and exercised real files through all eight layout and checkpoint combinations. The 32-version rows reported the following values. The next section records the separate Linux measurements.

| Owners | Unique chunks | Segment apparent bytes | Segment allocated bytes | Index apparent bytes | Index allocated bytes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 130 | 12,776,007 | 13,799,424 | 4,763,648 | 4,763,648 |
| 2 | 228 | 21,023,087 | 21,626,880 | 9,568,256 | 9,568,256 |
| 4 | 424 | 37,517,247 | 39,796,736 | 19,103,744 | 19,103,744 |
| 8 | 816 | 70,505,567 | 74,362,880 | 37,097,472 | 37,097,472 |

## Linux check after integrating growth

On ARM64 Linux 7.3.9 with four virtual CPUs, 4 GiB RAM and tmpfs, the release fixture verified all stored objects after reopen and reproduced the modeled byte counts above. The real Store used the growth branch at 83382b8. At 32 versions, summed allocation from filesystem metadata was as follows.

| Owners | Allocated segment bytes | Allocated index bytes |
| ---: | ---: | ---: |
| 1 | 12,779,520 | 1,802,240 |
| 2 | 21,024,768 | 3,469,312 |
| 4 | 37,523,456 | 6,819,840 |
| 8 | 70,524,928 | 13,500,416 |

The layout with eight owners consumes 5.76 times the combined file allocation of one owner. This is an unusually similar set of objects. It illustrates the cost of scattering shared chunks across independent owners. Use the [multiple workload comparison](AFFINITY.md) to evaluate the resulting tradeoff with load balance.
