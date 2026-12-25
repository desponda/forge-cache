# REAPI chunk reuse

Run against a disposable trusted loopback owner that advertises REAPI 2.13
or newer, SHA-256 and split-blob support. Use a fresh store for each live arm
or repeat to avoid carrying over materialized chunks.

```sh
cargo run --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse -- 19000
cargo run --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse -- 19000 sparse-edit --serial
cargo run --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse -- 19000 sparse-edit --parallel
cargo run --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse -- 19000 inserted-prefix --parallel
```

Each variant uses a distinct deterministic 8 MiB base object. The default
keeps the original object pair and inserts 38 bytes at offset 4,093.
The sparse edit flips one byte at each of four offsets without changing the
size. The prefix arm inserts the same 38 bytes at offset zero. Variation in
base corpus means these are reuse examples for three edit shapes. They do
not isolate the causal effect of edit placement on a common corpus.

| Variant | A / B CDC v1 chunk positions | B distinct chunk reads | B response payload bytes | Matching suffix bytes |
| --- | ---: | ---: | ---: | ---: |
| Default interior insertion | 103 / 103 | 1 | 69,703 | 8,318,943 |
| Sparse edit | 99 / 99 | 4 | 333,444 | 2,055,120 |
| Inserted prefix | 102 / 102 | 1 | 112,337 | 8,276,309 |

These are offline fixture calculations for Forge CDC v1. A live result
requires exact bytes and SHA-256 for both reconstructed blobs, at least
one matching tail chunk, and a positive partial B download. The driver
checks the B mapping before requesting chunks and has no whole-blob
fallback.

The default and `--serial` keep one outstanding chunk read. Select
`--parallel` to allow at most four on the same gRPC channel. Both modes
lay out the verified chunks in mapping order. Successful read counts
and byte totals are identical for matching mappings. A failed or short
chunk cancels pending reads and produces no success receipt. The receipt
records the configured `chunk_transfer_limit`.

Each object has one sized reconstruction buffer. The combined chunk data
held by outstanding reads is capped by the distinct missing bytes of the
object being reconstructed. The total does not include the input fixtures,
retained A reconstruction, mapping metadata, or transport and decoder
buffers.

The success receipt separates encoded mapping request and response
protobuf bytes from ByteStream response payload. Mapping response totals
count all messages and all repeated digest positions. The gRPC record
total adds five framing bytes per message and excludes HTTP/2 framing.
The B read count covers each unique absent digest and size once, even if
the digest appears multiple times in B. The legacy receipt reports logical and transferred payload bytes.
It omits timing, disk and physical network measurements.

## Compare chunk transfer overhead

Pair these commands against equivalent fresh stores and rotate the arm order.

```sh
cargo run --release --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse -- 19000 sparse-edit --serial --wire
cargo run --release --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse -- 19000 sparse-edit --parallel --wire > parallel.json
cargo run --release --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse -- 19000 sparse-edit --batch > batch.json
cargo run --release --locked --offline --manifest-path native/service/Cargo.toml --example chunk-check -- transfer parallel.json
cargo run --release --locked --offline --manifest-path native/service/Cargo.toml --example chunk-check -- transfer batch.json
```

`--batch` sends one BatchReadBlobs RPC at a time, with at most 64 distinct
digests and less than 3 MiB of expected identity payload. A smaller
advertised byte limit takes precedence. The cold A phase exercises roughly
100 chunks. At the 3 MiB server limit the offline CDC v1 model predicts
three A batches and one B batch for each of the three corpora. Compare B
separately because the edit determines the number of misses. Any wrong, missing, duplicated, compressed or corrupt reply fails
the run. Batch mode does not fall back to ByteStream.

`--wire` and `--batch` emit `forge-chunk-reuse-transfer-v1`. The legacy
receipt is still emitted for plain ByteStream runs. `download_a` and
`download_b` expose chunk counts, RPCs, protobuf and gRPC record bytes,
actual identity payload and elapsed time. Elapsed time includes read
planning, RPCs, reconstruction and exact SHA-256 and byte verification.
It excludes connection setup, upload and mapping. The mapping counts remain
separate. The gRPC counts include five-byte message headers. They exclude
HTTP/2 frames, metadata, TCP and retransmissions. Compare repeated verified
runs before drawing throughput conclusions.

Each transfer envelope records the first reconstructed offset, SHA-256
of the ordered digest-and-length pairs, both protobuf sizes, and one
identity payload length per response message. A digest-and-length pair
is the lowercase 64-byte hex digest followed by an unsigned eight-byte
big-endian size. The checker reconstructs the exact CDC v1 digest order
and groups for the recorded batch limit. It checks standard Forge
protobuf encodings, including omitted default success fields on batch
items. It verifies the receipt's claims against the fixture and byte
arithmetic. It does not attest timing or independently capture traffic.
Use `chunk-check CONSOLE_LOG` for the original fresh/reopen format.

Run the fixture and refusal tests offline.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse --example chunk-check
```
