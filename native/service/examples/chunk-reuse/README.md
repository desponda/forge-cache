# REAPI chunk reuse

Run against a disposable trusted loopback owner that advertises REAPI 2.13
or newer, SHA-256 and split-blob support. Use a fresh store for each live arm
or repeat to avoid carrying over materialized chunks.

```sh
cargo run --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse -- 19000
cargo run --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse -- 19000 sparse-edit
cargo run --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse -- 19000 inserted-prefix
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

The success receipt separates encoded mapping request and response
protobuf bytes from ByteStream response payload. Mapping response totals
count all messages and all repeated digest positions. The gRPC record
total adds five framing bytes per message and excludes HTTP/2 framing.
The B read count covers each unique absent digest and size once, even if
the digest appears multiple times in B. The receipt reports logical and
transferred payload bytes and makes no timing, disk or physical network
measurement.

Run the fixture and refusal tests offline.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --example chunk-reuse
```
