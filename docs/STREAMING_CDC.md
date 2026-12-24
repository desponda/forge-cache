# Streaming Gear CDC v1 experiment

The [Rust example](../native/examples/streaming_cdc.rs) emits ordered chunk lengths and SHA-256 digests from a `BufRead` source. It carries the Gear accumulator, chunk length and SHA-256 state across short reads. The first 16 KiB of a chunk are hashed for its digest and skipped by Gear. The first subsequent Gear match cuts after the matching byte. At 256 KiB the iterator cuts regardless of Gear. A clean EOF emits any remaining tail and an empty source emits no chunks. A read error ends iteration without emitting the incomplete tail. Earlier completed chunks are provisional until the caller validates the entire object.

Each refill continues at the same byte offset in the chunk. Gear sees the same sequence of bytes in the same order, and SHA-256 receives the same prefix through the cut. A refill alone can neither reset state nor emit a chunk. The iterator holds constant state and borrows bytes from the supplied reader. The caller sets the source buffer ceiling. The example derives its table from the published [CDC v1 rule](decisions/0001-native-cdc.md), which lets it exercise the existing slice splitter without a new library API.

## Reproduce

Run from the repository root with the pinned Rust dependencies available to Cargo.

```sh
cargo test --offline --locked --release --manifest-path native/Cargo.toml --no-default-features --example streaming_cdc --test compatibility -- --nocapture
cargo run --offline --locked --release --manifest-path native/Cargo.toml --no-default-features --example streaming_cdc
```

The tests compare every ordered length and digest against the current slice splitter with one-byte reads, irregular reads, and fixed 64 KiB and 256 KiB reads. Pinned lengths from the existing reference vectors exercise the 16 KiB and 256 KiB edges, the first Gear cut, repeated chunks and a prefix edit. A source error after a complete chunk and a partial tail must yield an error. The generated 17 MiB plus 13 byte test advances an independent generator into a separate 256 KiB oracle window and takes just the first result from `split`. That much lookahead suffices to find the next boundary or the true tail. The streaming input also uses a 256 KiB reader ceiling. Neither side materializes the object or accumulates its chunk list.

The benchmark keeps the same 8 MiB seed-42 fixture in memory for both paths. Both split and hash every chunk. A preflight checks all 99 ordered lengths and digests and the pinned sum of squared lengths. Five pairs alternate order, with 16 scans per timed sample. Each output line reports all elapsed nanoseconds for a single frame size. Streaming timings include creating the buffer and copying the synthetic frames. Fixture generation and the preflight fall outside the timed loop.

## Local measurement

One network-disabled ARM64 Linux VM run used Linux 7.3.9, 3.82 GiB guest RAM and Rust 1.101.0 in release mode. The benchmark used one thread and memory-resident data, with no storage operations in the timed loop. Times below are milliseconds per 128 MiB sample, in pair order.

| Frame | Path | Trials (ms) | Median (ms) | Range (ms) |
| --- | --- | --- | ---: | --- |
| 4 KiB | Slice | 254.275, 253.755, 253.375, 254.338, 254.763 | 254.275 | 253.375–254.763 |
| 4 KiB | Streaming | 254.690, 255.019, 272.238, 257.399, 256.109 | 256.109 | 254.690–272.238 |
| 64 KiB | Slice | 255.521, 254.547, 252.842, 256.627, 253.896 | 254.547 | 252.842–256.627 |
| 64 KiB | Streaming | 256.624, 256.352, 255.373, 254.836, 257.534 | 256.352 | 254.836–257.534 |

Streaming took about 0.7% longer at the median in both sets. The 4 KiB set included a 272 ms streaming sample. This run measures in-memory chunking and digest work for one object shape. Transport, staging, publication and concurrent foreground work remain unmeasured.

## Corpus reconstruction and frame accounting

The `cdc-corpus-boundary-v1` test visits the [placement corpus](../native/examples/placement_reuse/corpus.rs) in its original order, including reordered archives, edited linked objects, unrelated tiny objects and regenerated objects. For each frame size it reconstructs 512 objects and 360,769,592 bytes through 4,868 ordered chunks. A test reader copies the bytes actually consumed by CDC into one staging buffer. Each emitted chunk must match the corresponding slice-split chunk byte for byte and identify the staged bytes with its length and digest. The test incrementally hashes the reconstructed object and compares that digest with the source object's SHA-256.

The first-chunk input measure counts bytes pulled into the reader through the first completed chunk, including any unread remainder in its final frame. The slice oracle independently determines the first boundary. The test requires exactly the number of bytes needed to reach that boundary in whole frames, capped by object length. Tiny objects also require an observed EOF before the first chunk is returned. Read-ahead is the difference between bytes pulled and the first chunk length.

The offline ARM64 Linux VM produced the following exact byte counts. Means are rounded down and all other values are extrema across the corpus.

| Reader frame | First chunk input range | Mean first chunk input | Max first chunk read-ahead | Peak staged chunk payload | Peak staged plus unread payload |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 64–262,144 | 58,110 | 4,068 | 262,144 | 266,231 |
| 64 KiB | 64–262,144 | 82,022 | 65,235 | 262,144 | 326,200 |
| 256 KiB | 64–262,144 | 196,710 | 245,732 | 262,144 | 522,751 |

Peak staged payload counts bytes retained for the current chunk before its handoff. The combined peak counts those bytes plus unread frame bytes at refill. Consumption transfers bytes between the two counts and handoff clears the staging buffer. The buffers reserve up to one 256 KiB chunk plus one frame for payload. The measurements exclude the corpus generator's single reusable object, the oracle input and hash state, allocator overhead, process RSS and downstream queues. Input bytes measure how much data the reader pulled, with elapsed transport time outside this test.

## Path to adoption

The existing owner borrows slices of a verified full object. This candidate returns chunk metadata, so incremental admission would also need a way to stage the corresponding bytes under backpressure. A bounded staging buffer costs a copy and retains up to 256 KiB of payload per active chunk. A temporary spool can keep memory bounded but adds temporary storage, I/O and cleanup. Measure both with the transport and segment write path before changing admission. If the implementation is promoted, share the CDC v1 table and constants at that point and retain the pinned independent boundary fixtures.

Bound total buffered frames, staged bytes, chunk references, concurrent streams and temporary space. Validate the declared size, whole-object digest and clean request completion before publishing the manifest. Cancellation or a read error must discard or safely account for staged bytes and leave no new visible object. Test failure across payload sync, index commit, interruption and reopen. Measure per-stream and process memory, latency, write volume and recovery on the storage workload before increasing accepted object size.
