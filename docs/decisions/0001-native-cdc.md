# 1. Preserve CDC v1 boundaries in the Rust experiment

**Decision.** Keep [the historical reference splitter](../BOUNDED.md) independent and borrow slices of a complete input in [Rust](../../native/src/lib.rs). Reproduce the reference Gear table using RustCrypto [sha2 0.10.9](https://docs.rs/sha2/0.10.9/sha2/) once per process. This avoids a handwritten digest implementation or a generated table. Reset at each chunk, skip the first 16 KiB, then cut on 16 zero low bits or at 256 KiB. Only a final tail may be smaller.

Changing the algorithm or mask now would confound the effect of payload placement with a change in deduplication. Whole-object mode remains the control. The iterator allocates no per-chunk buffers but the caller still owns the entire object. A streaming implementation must preserve state across transport frames and pass the same vectors.

**Evidence.** From `native/` run `cargo test --locked` and `cargo run --release --locked --no-default-features --example chunk_bench`. The tests use reference lengths for repeated data, a seeded prefix edit and boundary cases. The example checks 99 chunks and a squared-length sum of 1,111,276,905,320 for the 8 MiB seed-42 fixture. One warmup precedes five trials of 16 scans. Timings cover in-memory splitting and aggregate checks only.

**Open decision.** Evaluate Rust for persistence by comparing inline and segmented payloads under matching durability, eviction and capacity constraints. Include reclamation and final checkpoint costs. Require verified reads after injected failures. Revisit placement if cleaning erases the write savings. The [Rust service](0004-rust-reapi.md) now serves gRPC requests directly.
