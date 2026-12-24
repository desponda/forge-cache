# Parallel replica wave load

`wave-load-v1` compares the same release `forge-service` executable with the parallel-wave setting unset and with `FORGE_CLUSTER_PARALLEL=1`. It uses a fresh router and three standard owners on IPv4 loopback for every trial. Both modes require all three acknowledgements. Use an executable built from a revision that implements the opt-in. The report records the requested mode and executable SHA-256. A binary that ignores the setting can otherwise produce two serial measurements.

## Reproduce

Run from the repository root on Linux with `/proc` and the pinned Rust dependencies cached. Record the source revision, dirty state, Rust version and trial filesystem with the report. Use `TMPDIR` to select the filesystem. The fixture removes its private trial directories on cleanup.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example wave-load
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --bin forge-service --example wave-load
native/service/target/release/examples/wave-load native/service/target/release/forge-service > /tmp/forge-wave-load.jsonl
```

Append `--quick` for one pair per case. The default runs five pairs per case, starting serial in odd-numbered pairs and parallel in even-numbered pairs. Keep every trial. Compare paired results within a fixed payload size and client count, and report each mode's median and range. The one-pair run is a smoke test.

## Workload

| Payload | Objects per measured phase | Concurrent clients |
| --- | ---: | --- |
| 4 KiB | 48 | 1 and 3 |
| 2 MiB | 12 | 1 and 3 |

Each client opens its own channel and warms it once with a distinct object of the same size. Both modes replay the same seeded payloads in each case. After warmup the clients run separate timed phases for ByteStream `Write`, `QueryWriteStatus` and CAS `FindMissingBlobs`. Each client has at most one RPC outstanding. Writes send at most 64 KiB per frame with contiguous offsets and a clean end. Each status reply must report the complete declared size. Every presence query pairs a written digest with a known absent one and requires exactly the absent digest in the response. Use `FindMissingBlobs` to assess lookup waves on revisions where `QueryWriteStatus` stays serial.

After measurement the fixture opens direct ByteStream clients to all three owners and reads every acknowledged object from each. It checks each frame against the original bytes and requires clean EOF at the exact length. A trial with an RPC failure or failed verification returns a nonzero exit. Successful-byte throughput counts logical object bytes once, regardless of replication. The per-owner payload cap is 64 MiB. Every RPC has a five-second deadline, with 40 seconds per trial and 180 seconds for the full run. At most one four-process trial runs at a time.

## Report

The first JSONL record describes the workload, host, filesystem type and executable. Each trial record includes operation counts, status-code errors, elapsed time, successes per second, and successful upload MiB/s. Latency percentiles use nearest rank over successful calls. With 12 or 48 samples per trial, p99 is the maximum observed sample. Phase timing includes client scheduling, request encoding, transport, service work and reply checks. Startup, warmup, replica verification and shutdown fall outside the timed phases.

`memory` records procfs `VmRSS` and lifetime `VmHWM` after warmup, after writes and after both metadata phases. Array order is router, then owners in group order. RSS samples can miss brief peaks. Lifetime high water includes startup and warmup, and the owner values are separate process measurements. The report measures a healthy local triple with strict acknowledgements. It leaves outage recovery, storage amplification, network behavior across hosts and actual per-request wave-versus-serial fallback counts unmeasured.
