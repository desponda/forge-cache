# Native index and segmented-payload cost fixture

`native/service/examples/index-cost/main.rs` measures the actual Rust `Store` and redb files with deterministic synthetic data. It does not modify service policy or claim to measure device writes. Segment bytes are `payload.v1.seg` file-length growth: the actual unique chunk bytes appended by Store. Allocated bytes come from file metadata (`st_blocks * 512` on Unix) and describe filesystem allocation, not drive I/O.

## Reproduce on Linux

From the repository root, build and run the example with the locked native service package:

```sh
cargo run --offline --locked --manifest-path native/service/Cargo.toml --example index-cost
```

The example creates one mode-0700 temporary root and removes it on exit. It emits JSON Lines for each case, the first random-object size where closed segment allocation strictly exceeds total closed index allocation, and separate byte/object/part quota probes. The fixtures use at most 16,384 objects or 64 MiB of expected unique payload per case. No network access or extra dependencies are needed.

The base seed is `0x93d617785eed0042`. Case seeds are in each JSON row. The ten random size points have 32 distinct objects each from 1 byte through 256 KiB. Tiny rows contain 256, 4,096 and 16,384 distinct 16-byte objects. The prefix-shifted case uses sixteen objects with 1–16 random prefix bytes, a common 512 KiB body and distinct 4 KiB suffixes. The high-sharing case uses the same 512 KiB common prefix in sixteen objects and distinct 4 KiB suffixes. Store batches stay within its 4,096-item and 3 MiB request bounds.

For each case the fixture independently runs `forge_storage::split`, sums logical bytes and per-object parts, and sums the lengths of unique chunk digests. It configures Store's byte, object and part limits to those exact expected totals. It checks each read byte-for-byte before close and after reopening, checks Store inventory and audit totals against the independent model, and requires the segment file length to equal unique indexed chunk bytes. Separate probes verify byte, object and part limit refusals do not append payload; the byte and object probes also verify previously admitted data remains readable.

The index observations include apparent and allocated file bytes immediately after opening an empty store, after insertion while the Store is open, and after Store close. Each populated index is compared with a separately opened and closed empty store. The open-to-close difference alone can mislead because redb may reserve or flush file space on close; the closed-empty baseline shows fixed initial file cost separately from growth above it. The JSONL crossover row reports `first_random_object_size_where_payload_exceeds_total_index_allocation`: the first random-object size where total closed segment allocated bytes are strictly greater than total closed index allocated bytes. It uses `segment_allocated_bytes_after_close > index_allocated_bytes_after_close`; an equal allocation is not a crossover.

## Host run recorded here

One run used the exact Store sources from `93d61778fbefdf04971a6eed7eb9dfcb757bf5f9` in a temporary source archive. To execute on the available macOS host, only the copied `native/src/lib.rs` segment module gate was changed from Linux-only to Unix; Store, redb, segment, chunking and admission code were otherwise unchanged. The run used the debug profile and the filesystem backing `/private/tmp`. It is an APFS host observation, not Linux production evidence. The temporary tree and all store files were removed after output capture.

| Case | Objects | Logical bytes | Segment bytes | Index while open after puts | Index after close | Empty index after close | Index growth above empty | Allocated index / segment after close |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| random 16 KiB | 32 | 524,288 | 524,288 | 1,589,248 | 3,686,400 | 3,686,400 | 0 | 3,686,400 / 524,288 |
| random 64 KiB | 32 | 2,097,152 | 2,097,152 | 1,589,248 | 3,686,400 | 3,686,400 | 0 | 3,686,400 / 2,097,152 |
| random 128 KiB | 32 | 4,194,304 | 4,194,304 | 1,589,248 | 3,686,400 | 3,686,400 | 0 | 3,686,400 / 4,194,304 |
| random 256 KiB | 32 | 8,388,608 | 8,388,608 | 1,589,248 | 3,686,400 | 3,686,400 | 0 | 3,686,400 / 8,388,608 |
| tiny 16-byte objects | 16,384 | 262,144 | 262,144 | 8,957,952 | 8,957,952 | 3,686,400 | 5,271,552 (321.75 per object) | 8,957,952 / 286,720 |
| prefix shifted shared body | 16 | 8,454,280 | 3,459,820 | 1,589,248 | 3,686,400 | 3,686,400 | 0 | 3,686,400 / 3,461,120 |
| high sharing common prefix | 16 | 8,454,144 | 741,684 | 1,589,248 | 3,686,400 | 3,686,400 | 0 | 3,686,400 / 745,472 |

On this filesystem the index file stayed at its 3,686,400-byte empty-store size through the 32-object random sweep, while the 16,384-object tiny case grew by 5,271,552 bytes. For random objects, total allocated index space first fell below allocated segment space at 128 KiB per object. Prefix shifting retained 4,994,460 fewer segment bytes than logical bytes; the fixed index footprint remained about the same size as the segment allocation. The high-sharing case retained 7,712,460 fewer segment bytes than logical bytes, while its closed empty-store index footprint dominated payload allocation.

All cases reported successful pre-close and post-reopen byte checks and exact object/part/byte quota totals. The byte, object and part rejection probes each reported that prior data remained intact. These are single-run file observations on APFS. They do not establish Linux allocation, redb growth at larger cardinalities, device write counts, or production performance. The Linux run of the documented command is still required before using these figures for deployment sizing; preserve all rows and compare them with the same seed and configuration.

## ARM64 Linux check

Release build on Linux 7.3.9, tmpfs, four virtual CPUs, 4 GiB RAM with the Store at 83382b8. All byte, object and part quota probes passed. In the 32-object sweep, 65,536 bytes was the first tested size at which allocated segment bytes (2,097,152) strictly exceeded total allocated index bytes (1,630,208). The 16,384-object case with 16-byte values allocated 8,204,288 index bytes for 262,144 segment bytes. Include a separate metadata capacity budget even on deployments with large payload savings. These observations reflect this file layout and filesystem.
