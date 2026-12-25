# Mixed presence lookups across shard groups

`group-load` compares release binaries that both support
`FORGE_CLUSTER_PARALLEL=1`. Build the router and owner service executable
from each revision. The example takes one binary per invocation and starts
all service processes from that binary. Keep the host, filesystem, workload
profile, and service build settings fixed across runs.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example group-load
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --example group-load
bench=native/service/target/release/examples/group-load
"$bench" "$BASELINE" --quick
"$bench" "$CANDIDATE" --quick
"$bench" "$BASELINE" --trials=5 > group-baseline.jsonl
"$bench" "$CANDIDATE" --trials=5 > group-candidate.jsonl
```

Use Linux with procfs and cached Rust dependencies. Record the binary revisions,
build profile, host, and temp filesystem. Alternate binary invocation order
when collecting additional repeats. The fixture binds only IPv4 loopback,
starts at most one router and twelve real owners, and runs one topology at
a time. Stores are private and disposable. The process supervisor bounds
startup and reaping, including cleanup on interruption.

## Workload

One, two, and four groups each use three standard owners per group and strict
replica acknowledgement. The router sets `FORGE_CLUSTER_PARALLEL=1` in both
binary runs. The comparison isolates the candidate's two-group dispatch from
any existing parallelism within each replica triple. The single-group case
provides a control.

The trace uses 128 distinct, deterministic 64-byte blobs. Four virtual
buckets each contain 16 present and 16 absent digests. The same keys map
those buckets onto the one-, two-, or four-group placement. Owners receive
only the present digests for their group. Seeding checks each write
acknowledgement and verifies both classes directly on each owner.

Each call contains 32 shuffled digests, split evenly between present and
absent items and across the four virtual buckets. The request order and
exact ordered missing response are fixed in the trace. The oracle checks
the digest and size of every returned item, including order and
multiplicity. The first JSONL record contains the trace and binary
fingerprints. Compare rows with matching trace fingerprints and call counts.

The single-client and eight-client phases each execute 384 requests by
default, or 64 with `--quick`. Each client uses its own channel, warms
that channel with eight checked requests, and runs at most one measured
request at a time. Phases replay the same request indices and partition
them across active clients. The topology and client-count orders reverse
on alternating trials. Timing excludes setup, warmup, process sampling,
and cleanup. RPCs have a five-second deadline, each phase has 25 seconds
including its warmup, and each topology has 45 seconds.

## Report

- Verified calls per second and verified digests per second count only
  replies that pass the oracle. Attempt rate includes refused calls.
- Nearest-rank p50, p95, and p99 are reported for all attempts and separately
  for verified replies. Compare refusals alongside latency so early
  backpressure cannot masquerade as faster successful calls.
- `ResourceExhausted` is counted separately as an admission refusal. Other
  errors, a response mismatch, an incomplete phase, or zero verified calls
  fail the invocation. Retain failed rows with the measurements.
- Linux reports router and owner RSS and lifetime high-water marks before
  and after each phase. Lifetime high water includes startup and prior
  work. Endpoint RSS readings can miss brief peaks.

Keep all trials and compare the medians and observed ranges separately by
group count and client count. The quick run checks fixture behavior on a
small machine. Healthy closed-loop presence traffic leaves restart recovery,
independent failure domains, sustained queue pressure, and readiness gates
to separate tests.

## Paired local results

ARM64 Linux 7.3.9, four vCPUs, tmpfs, Rust 1.101.0. Compare the release service at `04d9a38` with the scheduling change over that same revision before integrating the separate edge repair feature. The binary SHA-256 prefixes were `3158b8f85c5538` and `8ce2fd1806d400`. Trace SHA-256 starts with `496d51bfca0e8860`. Run each binary with `--trials=1` in baseline, candidate, candidate, baseline, baseline, candidate order. Each row shows medians of three phases per build, with baseline first. A phase attempts 384 calls.

| Groups | Clients | Verified calls/s | Refused | Verified p99 ms | Router high water KiB |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 4631 → 4603 | 0 → 0 | 0.306 → 0.284 | 7052 → 7100 |
| 2 | 1 | 3148 → 3680 | 0 → 0 | 0.416 → 0.351 | 7284 → 7452 |
| 4 | 1 | 1864 → 2370 | 0 → 0 | 0.669 → 0.544 | 7692 → 7768 |
| 1 | 8 | 5410 → 6759 | 284 → 0 | 1.862 → 2.120 | 7288 → 7504 |
| 2 | 8 | 3998 → 5197 | 304 → 0 | 1.979 → 2.443 | 7532 → 7800 |
| 4 | 8 | 2356 → 3302 | 318 → 0 | 2.584 → 3.641 | 7840 → 8244 |

An earlier experiment paired groups without admission waiting. With eight clients and four groups it still refused a median 309 calls, with 2626 verified calls/s. The final candidate lets admitted presence requests wait for shared capacity within one 100 ms window. All 6912 measured candidate calls succeeded. Successful p99 rose under concurrency and the router used more memory. Baseline successful latency excludes many refused requests. Keep parallel mode opt-in. This is a fan-out workload on one host. The same 32 digests touch more groups as width grows, increasing RPC work per call.
