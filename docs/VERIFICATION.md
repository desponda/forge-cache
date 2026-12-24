# Verification and benchmark protocol

## Existing baseline

On main use Linux x86-64, Node 24 and Bazel 7.6.1. The workflow pins the Linux Bazel binary by SHA-256.

    npm ci --ignore-scripts
    node --test
    npm run replay
    npm run smoke:linux

The replay compares SQLite database and WAL contents around verified reads. It cannot detect identical rewrites. The smoke test runs a 5 MiB fixture with separate Bazel output bases and checks both transports.

## M1 verification workloads

Provide a single documented local command and a short CI mode. Generate fixtures from a fixed seed without network access. Include a versioned, small machine-readable result and a concise report. Keep large traces, databases and machine identifiers out of Git.

1. **Known answer.** Compare CDC and whole-object modes on the same 8 MiB payload, one-byte prefix edit, repeated content and unrelated pseudorandom objects. Verify every returned byte. Include tiny independent objects to expose chunk and index overhead.
2. **Pressure.** Warm to at least 90% of the payload cap. Ingest at least five times that cap while repeatedly requesting a fixed hot set. Replay identical ordered operations per policy. Track misses and actual rebuilds. Measure read-only and mixed phases separately.
3. **Independent accounting.** Derive live unique bytes from distinct reachable chunk IDs, including repeat references and AC replacements. Compare with the database and API at the same revision. Check failed writes, crash or rollback, reopening and stale action behavior.
4. **Real build.** Verify original cold, clean warm and edited builds over both protocols. Check cache evidence and bytes. Include compiler-produced artifacts when tools are available. Record toolchain versions.

## Reporting rules

Record Git SHA, dirty state, workload version, commands, seed, OS, CPU, RAM, filesystem, runtime, cache budget, concurrency, journal settings and warmup. Label shared cloud runners. Alternate comparison order, run at least five measured trials per variant outside CI, and publish all trials, median and range. For latency record the sample count, p50, p95 and p99. Flag insufficient samples. Do not compare independent machines as if paired.

| Measure | Definition |
| --- | --- |
| Deduplication savings | 1 minus unique live payload divided by live logical bytes at the same snapshot |
| Hit rate | Verified successful cache lookups divided by eligible lookups, split by CAS and AC |
| Refresh bytes | Payload bytes rewritten to retain an entry because it was read |
| Application write ratio | Measured application writes divided by new encoded payload admitted in the interval. Report raw bytes when denominator is zero. |
| Host writes | Isolated device counter delta with named counter and units. Report unavailable on shared hardware without attribution. |

Report insert, metadata, journal and maintenance writes separately where observable. Never sum overlapping layers. Explain how measurements are collected and what they omit. A noisy timing regression triggers investigation. Integrity violations, dangling references, quota violations and read refresh writes fail the run.

## Benchmark v2

Run `node tools/benchmark.mjs > /tmp/forge.json` on Linux from a clean checkout. Add `--ci` for one pair. Compare phases with matching `requestHash`, the SHA-256 of concatenated compact JSON arrays for fixed requests. Each put includes the operation, kind, key and content digest. Each get includes the operation, kind and key. The mixed phase pins 384 requests independently of any cache misses. The separate `operationHash` includes repair puts and get outcomes. Phase time includes both hashes, validation and repairs. Avoid pooling v1 and v2 timings.

Each phase records process CPU microseconds, endpoint RSS in bytes and Linux [process I/O](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html) around replay. These include harness work and sampling overhead. RSS endpoints can miss peaks. The `close` map measures each store close separately, including any final checkpoint. Setup, audits and cleanup fall outside both intervals.

- `wchar` counts bytes accepted by write-like calls and `syscw` counts calls. Both include unrelated process traffic.
- `write_bytes` tracks bytes charged for writes to storage and `cancelled_write_bytes` tracks cancelled writeback separately. Neither measures NVMe host writes. Missing, unsafe or regressing counters yield null.
- Linux `allocatedBytes` sums 512-byte blocks reported for the database, WAL and shared memory after the phase. Other platforms report null. This snapshot can miss temporary peaks and shared filesystem extents.

## HTTP pair v1

On a clean Linux checkout with Node 24, Python 3, Rust 1.89+, a C compiler and procfs, install dependencies with `npm ci --ignore-scripts`. Run `python3 scripts/http_pair.py > /tmp/forge-http.json`. Set TMPDIR to select the filesystem. The runner builds the locked release, alternates five pairs of fresh stores and checks every response. It binds both implementations to loopback on ephemeral ports.

Each 64 MiB store gets 16 warmup PUT/GET pairs, then 128 distinct 60 KiB PUTs each followed by an immediate GET. This tests low occupancy and warm reads. The client includes TCP connection setup in latency. GET validation falls outside request latency but inside elapsed time. Server CPU covers the measured loop. Peak process RSS includes startup. Node also starts an idle gRPC listener. Both use SQLite WAL/FULL. Rust separately syncs segments and limits physical segment length. Node limits live unique payload. Do not extrapolate to eviction, concurrent load or equal device writes.

## Rust REAPI service

On Linux with Rust 1.89 or newer, run from the repository root.

    cd native/service
    cargo test --locked
    cargo clippy --locked --all-targets -- -D warnings
    cargo build --locked --release
    cargo tree --locked --edges normal
    cd ../..
    npm ci --ignore-scripts
    node scripts/native-grpc.mjs native/service/target/release/forge-service

The final two commands provide the independent Node 24 test client. Only the Rust binary is needed to serve requests. For manual checks use an empty private directory and an available local port.

    native/service/target/release/forge-service "$(mktemp -d)" 9092

Use the same directory on restart. A fresh directory starts a new cache. See [decision 0004](decisions/0004-rust-reapi.md) for supported methods and persistence guarantees.

With Bazel 7.6.1 on PATH, run `bash scripts/linux-smoke.sh native/service/target/release/forge-service`. Separate output bases exercise a 5 MiB cold build, a warm gRPC hit and an edited-input rebuild. Each pass checks exact bytes. The Node process in the fixture generates input data. The server runs entirely in Rust. Omit the binary argument to test both reference transports.
