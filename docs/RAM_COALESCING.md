# Coalescing frontend RAM fills

On a trusted single-owner loopback [RAM frontend](FRONTEND_RAM.md), set `FORGE_FRONTEND_RAM_COALESCE=1` to share overlapping eligible cold reads of the same SHA-256 digest and declared size.

    FORGE_FRONTEND_RAM_BYTES=67108864 FORGE_FRONTEND_RAM_COALESCE=1 forge-service frontend 9101 9092

The setting defaults to 0. A zero RAM budget leaves coalescing inactive. The frontend validates the resource and range before checking resident content and before joining a fill. Partial misses and full reads that exceed cache fill limits keep their existing relay path.

## Verification, admission and lifetime

The flight owns one owner request and one verification buffer. It shares the result after successful gRPC EOF, exact length and SHA-256 verification. Each verified flight is one observation for [RAM admission](RAM_ADMISSION.md). With second-hit, the first successful wave still needs a subsequent independently verified owner read before the object can become resident. A failed owner reply reaches existing participants as a gRPC error. The flight unregisters on completion so a subsequent request can retry.

The active registry has room for at most four digest-and-size keys. Readers acquire their existing global transfer permits before joining, so there are at most four active participants across all keys, with those slots also shared by uploads. The existing waiting queue and timeout still apply. A participant polls the shared future while holding its async mutex. Cancellation releases that mutex so another participant can resume the same owner stream. The registry holds weak references. If all participants cancel, the stream and unfinished buffer are dropped without a background task. Each participant keeps its permit through response delivery and has its own deadline. The shared owner work keeps the initiating request's deadline, which later arrivals do not extend.

A completed flight's bytes can be held by eligible waiting or delivering readers. Every such allocation is charged to at least one transfer permit and cannot exceed 4 MiB. The existing 16 MiB bound for extra fill and reader-pinned payload buffers still applies. Allocator, encoded response, and transport memory are separate. The flight registry prunes dead keys at the next registration and never retains their payload.

When the optional frontend metrics are present, classify each caller by its initial resident lookup. Joined cold calls are misses and increment the unlabeled `coalesced_joins_total` series. Successful verification or failure of the shared owner attempt counts once. A first verified second-hit observation can leave resident gauges unchanged. Individual follower cancellation can leave the owner attempt running and does not record an owner failure in that case.

## Local verification

From a clean Linux checkout with the pinned Node dependencies installed, run the focused Rust and wire checks.

    cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service frontend::ram
    cargo build --locked --manifest-path native/service/Cargo.toml
    node scripts/native-ram-coalescing.mjs native/service/target/debug/forge-service
    node scripts/native-ram.mjs native/service/target/debug/forge-service
    node scripts/native-ram-admission.mjs native/service/target/debug/forge-service

The coalescing fixture holds the owner reply until overlapping reads occupy the transfer slots. It uses the same RAM budget and first-hit admission in both trials. Four concurrent cold reads make four direct owner RPCs with coalescing off and one with it on. Every response is compared with the exact input bytes. Additional stages test the fifth-reader refusal, transfer-slot recovery, cancellation of the driver, cancellation of the last participant, partial bypass, shared corrupt replies and second-hit publication. Eight additional waves each cancel both readers of one key while a separate key continues, then verify that the cancelled key requires two clean fills. The Rust tests force handoff and retry order independently and check the registry ceiling. The [cold-wave benchmark](RAM_LOAD.md#overlapping-cold-fills-v3) measures sustained overlap in bounded bursts and samples memory. This measures owner calls for a controlled cold burst. It does not measure sustained memory, tail latency or owner-load reduction for build traces.
