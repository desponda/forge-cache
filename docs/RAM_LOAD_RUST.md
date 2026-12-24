# Rust client for mixed RAM admission v2

The `ram-load` Cargo example runs the [mixed-v2 RAM experiment](RAM_LOAD.md#mixed-admission-workload-v2) with the service package's generated Tonic clients. It compares first-hit and second-hit using the same Forge service binary, 1 MiB frontend budget and 64 MiB owner budget. The Node command remains available for comparison.

From the repository root on Linux, with the pinned Rust dependencies in the Cargo cache, run:

    cargo build --locked --offline --release --manifest-path native/service/Cargo.toml
    cargo run --locked --offline --release --manifest-path native/service/Cargo.toml --example ram-load -- native/service/target/release/forge-service 6

The pair-count argument accepts 1 through 8 and defaults to 1. Each pair alternates the policy order and emits one JSON line. Use `TMPDIR` to choose the filesystem. Run only with a trusted local Forge executable. Each trial creates its own private directory, starts fresh processes on IPv4 loopback, and clears inherited service environment settings. The supervisor kills and reaps its disposable children when a trial ends and on SIGINT or SIGTERM. Startup, metrics and RPCs have individual deadlines, and each trial has a 120-second deadline. Startup failures, verification errors and unexpected owner counts make the command exit nonzero.

The workload has the same 132 seed-42 xorshift32 objects of 256 KiB and the same lane order as Node mixed-v2. The example checks the hard-coded Node workload fingerprint `6f6be2be214ac939b1b14e27145dae6c59d7e45370a94b8424470fed8e6a5d7b` before making requests. The 8 warmup reads, 8 cold prelude reads, 160 interleaved reads and 4 post-scan probes must produce owner-call deltas of `[4, 8, 160, 3]` for first-hit and `[8, 8, 120, 0]` for second-hit. No calls may join at the owner. The example checks every seed acknowledgement and each read's bytes, frame sizes, length and terminal gRPC status. It stops dispatch after a failed burst and keeps all attempted replies in the latency distribution.

Results include the Forge binary SHA-256, workload hash, host metadata, read counts, owner counters, throughput and p50, p95 and p99 by phase and traffic class. Linux samples the owner, frontend and client `VmRSS` before and after each phase and every 25 ms during it. RSS is null off Linux. Timings exclude seed uploads, channel setup and owner metric scrapes. Record the source revision, dirty state, Rust toolchain and build profile alongside comparisons.

The Rust client opens a separate Tonic channel per lane and polls each burst on a current-thread Tokio runtime. Node may share a transport between its four clients. The matching workload hash makes the request trace comparable. Measure both clients on the same Linux release build before treating timing or RSS results as interchangeable.

    cargo test --locked --offline --manifest-path native/service/Cargo.toml --example ram-load
    cargo clippy --locked --offline --manifest-path native/service/Cargo.toml --example ram-load -- -D warnings

The focused tests compare the complete corpus and schedule against the Node fingerprint and check phase expectations, loopback startup parsing, metric counter parsing and byte validation.

## Linux workload comparison

The Rust client ran two alternating release pairs on ARM64 Linux 7.3.9 with four virtual CPUs, 4 GB RAM and tmpfs. The workload hash matched the [Node mixed-v2 run](RAM_LOAD.md#mixed-admission-workload-v2). First-hit warmup, cold, scan and post-scan phases made 4, 8, 160 and 3 owner calls respectively. Second-hit made 8, 8, 120 and 0 calls. The four phase differences matched in both orders and both clients. This checks repeatability of the requests and counters across drivers. Compare latency and throughput only within a single driver and build.
