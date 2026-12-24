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

Each client opens its own channel and warms it once with a distinct object of the same size. Both modes replay the same seeded payloads in each case. After warmup the clients run separate timed phases for ByteStream `Write`, `QueryWriteStatus` and CAS `FindMissingBlobs`. Each client has at most one RPC outstanding. Writes send at most 64 KiB per frame with contiguous offsets and a clean end. Each status reply must report the complete declared size. Every presence query pairs a written digest with a known absent one and requires exactly the absent digest in the response. Both metadata operations share one lookup gate.

After measurement the fixture opens direct ByteStream clients to all three owners and reads every acknowledged object from each. It checks each frame against the original bytes and requires clean EOF at the exact length. A trial with an RPC failure or failed verification returns a nonzero exit. Successful-byte throughput counts logical object bytes once, regardless of replication. The per-owner payload cap is 64 MiB. Every RPC has a five-second deadline, with 40 seconds per trial and 180 seconds for the full run. At most one four-process trial runs at a time.

## Report

The first JSONL record describes the workload, host, filesystem type and executable. Each trial record includes operation counts, status-code errors, elapsed time, successes per second, and successful upload MiB/s. Latency percentiles use nearest rank over successful calls. With 12 or 48 samples per trial, p99 is the maximum observed sample. Phase timing includes client scheduling, request encoding, transport, service work and reply checks. Startup, warmup, replica verification and shutdown fall outside the timed phases.

`memory` records procfs `VmRSS` and lifetime `VmHWM` after warmup, after writes and after both metadata phases. Array order is router, then owners in group order. RSS samples can miss brief peaks. Lifetime high water includes startup and warmup, and the owner values are separate process measurements. The report measures a healthy local triple with strict acknowledgements. It leaves outage recovery, storage amplification, network behavior across hosts and actual per-request wave-versus-serial fallback counts unmeasured.

## Initial local measurement

The development build on the parallel mirror branch used Rust 1.101.0, Linux ARM64, four virtual CPUs, 4 GiB and tmpfs. Release binary SHA-256 was `de7b664009859ce4da52bbe216a053abb3a41015620c32d8a6efbb33d6d801a6`. All 40 trials passed, including 3,600 direct replica reads. Each rate is the median successful RPCs per second across five trials with the observed range in parentheses. Router high water is the maximum KiB reported across those trials.

| Size | Clients | Mode | Write | Status | Presence | Router KiB |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| 4 KiB | 1 | serial | 2725.7 (2663.6–2755.3) | 3620.6 (3615.9–3672.4) | 3529.9 (3478.3–3547.8) | 6872 |
| 4 KiB | 1 | parallel | 4485.6 (4241.5–4657.5) | 6599.7 (5989.3–6881.1) | 6422.3 (6131.1–6470.8) | 6820 |
| 4 KiB | 3 | serial | 5782.7 (5565.1–5914.2) | 8831.0 (7862.9–9390.8) | 8186.6 (7906.8–8866.3) | 6924 |
| 4 KiB | 3 | parallel | 6247.7 (2644.6–6424.0) | 9114.9 (4985.6–9964.3) | 9508.5 (5463.4–9530.3) | 6944 |
| 2 MiB | 1 | serial | 28.0 (27.2–28.2) | 3298.6 (3158.6–3401.5) | 3301.5 (3254.2–3395.1) | 9320 |
| 2 MiB | 1 | parallel | 52.4 (51.0–53.2) | 5586.5 (5109.7–6083.4) | 5517.7 (5277.9–5833.7) | 9616 |
| 2 MiB | 3 | serial | 61.8 (61.3–62.0) | 6940.4 (5347.5–7602.2) | 7108.5 (6647.3–7785.3) | 13800 |
| 2 MiB | 3 | parallel | 61.6 (60.4–62.1) | 7969.9 (7338.1–8256.2) | 8346.6 (7988.0–8611.4) | 14132 |

Single-client medians improved across all three calls. Three-client large writes plateaued, and one small-object parallel trial fell below the serial range in every phase. These short trials cannot establish a cause. Repeat with longer runs under mixed load before changing defaults.
