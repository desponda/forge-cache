# Rust client for mixed RAM admission v2

The `ram-load` Cargo example runs the [mixed-v2 RAM experiment](RAM_LOAD.md#mixed-admission-workload-v2) with the service package's generated Tonic clients. It compares first-hit and second-hit using the same Forge service binary, 1 MiB frontend budget and 64 MiB owner budget. The [retired drivers](RAM_ADMISSION_TESTS.md#retired-node-fixtures) remain in Git history for comparison.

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

## Shared cold fills v3

Pass `--shared-v3` to compare coalescing off and on under second-hit admission. Use a service binary with `FORGE_FRONTEND_RAM_COALESCE` and the frontend join counter. The mixed-v2 command above remains available on the admission-only base.

    cargo run --locked --offline --release --manifest-path native/service/Cargo.toml --example ram-load -- native/service/target/release/forge-service 6 --shared-v3

The known-answer workload hash `57f4474d27628232f54c3d40d37dbb63f4c4ffa430cf4e59f281e92e8f7a6d72` covers the same corpus and lane order as Node shared-v3. Each trial warms no keys. The single-reader phase reads 32 distinct keys, the duplicate phase runs 64 four-reader waves on fresh keys, and the isolation phase reads 36 further distinct keys. The serial and isolation phases require exactly 32 and 36 owner RPCs in both trials. The duplicate phase allows 128–256 owner RPCs with sharing off and 64–128 with sharing on. The enabled run must observe at least one frontend join.

Each phase reconciles attempted requests with frontend hits and misses, direct owner RPCs with verified fills, and frontend joins with the initial miss count. A registration recheck can find a resident after the initial miss. The report distinguishes forwarded owner RPCs from owner-origin loads and owner-joined RPCs. A reduction in forwarded calls can exceed the reduction in origin loads because the owner also shares work. On Linux, shared-v3 records lifetime `VmHWM` for the three processes in addition to sampled RSS. Both measurements are null off Linux.

The trial supervisor gives a stopped child up to three seconds to be reaped. On interruption or cleanup failure, the destructor polls for at most 250 ms per child. If either child is still unreaped, the trial directory is retained and its path is reported.
