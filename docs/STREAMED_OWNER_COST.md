# Direct owner ByteStream cost

`streamed-owner-cost` runs one direct owner at a time on IPv4 loopback. It uses a fresh private store for every case and enables the dedicated large-owner profile. The supplied executable must be a trusted local Forge build. The example never opens an existing user volume. Use `TMPDIR` to select a filesystem that supports anonymous scratch files, and allow room for the segment, scratch, index, and filesystem overhead. A 128 MiB case can keep 128 MiB of committed segment bytes and another 128 MiB of scratch bytes live at once.

On Linux, build the exact service and driver to measure from the same checkout.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --manifest-path native/service/Cargo.toml \
  --bin forge-service --example streamed-owner-cost

native/service/target/release/examples/streamed-owner-cost \
  native/service/target/release/forge-service --case=16+37 > streamed-16-plus.jsonl

native/service/target/release/examples/streamed-owner-cost \
  native/service/target/release/forge-service > streamed-owner-cost.jsonl
```

The default runs four cases in order. `--case=16` selects the exact 16 MiB buffered boundary. `--case=16+37` selects the first staged size in the workload. `--case=64+37` selects the irregular mid-size body. `--case=128` selects exactly 128 MiB. Requests use the identity ByteStream encoding and repeat a fixed three-frame length pattern with a clipped final frame. A seeded counter generator produces distinct pseudorandom bodies and supports byte comparisons at arbitrary offsets. The client hashes the fixture outside the timed RPCs and uses frame-sized buffers throughout.

Each case measures these phases.

1. **Unique write** sends the new body. The acknowledgement and query must report the exact size. The segment must grow from zero to the object length.
2. **Duplicate write** sends the same body with another session. It must acknowledge the same size with zero segment growth.
3. **Range read** verifies 256 KiB plus 37 bytes from an unaligned midpoint and requires clean terminal status. The segment length must stay unchanged.
4. **Reopened full read** verifies every byte and the full digest after killing and reaping the first owner and reopening with `FORGE_REQUIRE_EXISTING_STORE=1`. The original acknowledgement must be queryable before any replay.
5. **Reopened replay** resends the original session from offset zero. The acknowledgement, subsequent query, and final segment length must still match.

The driver emits a `streamed-owner-cost-v1` workload record and one JSON line per completed case. Keep the exit status with the report. A nonzero exit leaves only earlier completed results and writes the failure to stderr. Readiness, RPCs, and child reaping have deadlines. SIGINT and SIGTERM cancel the run and invoke bounded direct-child cleanup. A child that cannot be reaped leaves its disposable directory for diagnosis.

Each phase records client elapsed nanoseconds, logical bytes sent or verified, segment lengths, and owner RSS and lifetime high-water marks before and after the call. Lifetime high-water marks can carry forward earlier peaks. Startup timings include readiness, client connection, and the capability check. Phase timings include client generation or verification, loopback transport, and the RPC. The fixture hash and status probes have separate timing boundaries from the phases. Timing samples are individual observations.

`proc_io_delta` reports differences from Linux `/proc/PID/io` in the same child. `null` indicates unavailable counters and zero is a reported zero. `rchar` and `wchar` describe bytes counted through process I/O calls. `read_bytes`, `write_bytes`, and `cancelled_write_bytes` follow Linux task accounting. They can differ from device traffic due to page cache, writeback, filesystem behaviour, or other processes. Segment length measures logical file length. Measure physical device bytes and flushes independently on an isolated device. A process restart on the same host leaves kernel caches and the physical failure domain in place.

Run the deterministic fixture, CLI, and counter checks with:

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --example streamed-owner-cost
```
