# Two-edge write load during an owner restart

`rejoin-load` starts two IPv4 loopback edges, one enrolled authority, and six
standard owners in two groups. Run on Linux with a release service that
supports [edge repair](EDGE.md#degraded-writes-during-owner-restarts). The
example takes one service binary per invocation. It sets
`FORGE_MIRROR_ACKS=2` and `FORGE_EDGE_REPAIR=1` on the authority and both
edges. The owners use standard settings. The authority stays up throughout
the experiment.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example rejoin-load
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --bin forge-service --example rejoin-load
service=native/service/target/release/forge-service
bench=native/service/target/release/examples/rejoin-load
"$bench" "$service" --quick
"$bench" "$service" > rejoin-load.jsonl
```

This uses disposable directories under `TMPDIR`, one fixed small corpus,
four clients, and one active fixture. Every process is supervised. A run
has a 48-second deadline including setup and verification. The fixture
also handles interruption and explicitly reaps its processes on success.
Record the Git revision, release settings, host, filesystem, and any
resource contention alongside the raw output.

## Schedule and verification

Four independent client channels, two per edge, write deterministic 32 KiB
objects. Each client has one in-flight upload. Every lane alternates target
groups within a phase. Each phase uses distinct keys, with the same number of
requests and objects per group. The default runs 32 requests per phase.
Quick mode runs eight. Before timing, each client checks that one unused
digest from each group is absent, warming the client and owner channels
without writing any data.

| Phase | Owner state |
| --- | --- |
| Healthy | All six owners available |
| Owner offline | First owner in group 0 has exited and stays offline for the entire write phase |
| Owner rejoining | Same owner starts on its enrolled port and original directory while clients write |

The first router repair snapshot after the offline phase must cover the
number of acknowledged writes in group 0. The fixture also asks each edge
to confirm one of its acknowledged degraded writes while that owner is
still offline. The unaffected group must have zero debt. A refused call
can leave replica writes and durable debt, so the snapshot count can
exceed the acknowledged count.

The final live `repair-status` observation must show an empty authority
queue. The fixture then reads every acknowledged object directly from all
three assigned owners and compares every byte through clean EOF. It issues
no retry writes or router reads during that verification. Direct copy
checks run after the timed writes.

## Report

The first JSONL record identifies the service and workload by SHA-256.
Each phase reports attempts, acknowledged writes, logical throughput,
admission and availability refusals, and nearest-rank p99 for all attempts
and acknowledgements separately. Per-edge, per-group acknowledgement
counts reveal whether both edges did useful work. Each phase must make
progress on both groups through both edges. Integrity errors fail the run.
The final record confirms which acknowledged writes passed direct replica
verification. Keep refusal counts alongside latency and throughput.

`ownerStartToReadyMs` covers the return launch to its address announcement.
`ownerReadyToObservedDrainMs` covers that announcement to the first empty
queue observation after the rejoining write phase. It includes any
remaining foreground writes and observation delay. The final row also counts
rejoining-phase RPCs that completed before the address announcement. Compare
these operational measures across matching runs. It does not identify the instant the last byte
was repaired.

The quick profile checks fixture behavior. Repeat the regular workload on
the same host to compare results. Authority outage and restart, prolonged
pressure, cross-host behavior, and production readiness remain separate
verification gates.

## Local comparison

Three alternating pairs used ARM64 Linux 7.3.9 with four virtual CPUs and tmpfs. Both release builds used Rust 1.101.0. The service at `55b765a` had binary SHA-256 prefix `5edb2357bf05`. The single-buffer, batched completion build had prefix `863c675107a7`. Run the same benchmark from this change with both binaries in baseline, candidate, candidate, baseline, baseline, candidate order. The sampler permits one observation per second. On a busy result the driver retries within four seconds. The first completed observation must match the expected obligations.

All six trials acknowledged all 96 writes and verified 288 assigned copies per run. Both edges confirmed degraded upload status. Values are medians of three trials per build. Each p99 is the largest of only 32 observations.

| Phase | Baseline writes/s | Candidate writes/s | Baseline p99 ms | Candidate p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Healthy | 3107 | 3156 | 2.12 | 1.83 |
| One owner offline | 1660 | 1614 | 5.52 | 4.85 |
| Owner returning | 1293 | 1424 | 8.03 | 7.99 |

Median time from readiness to observed drain was 2074 ms before and 2049 ms after. The sampling interval is too coarse to attribute that difference to the implementation. Offline throughput declined slightly. These short phases do not establish sustained capacity or prove a recovery speedup.

No rejoining-phase RPC completed before the owner's readiness announcement in any of the six trials. The separate offline phase establishes progress with one owner absent. These measurements give limited evidence of traffic during startup itself.

## Index completion cost

Run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --lib verified_page_reduces_index_writes_and_sync_requests -- --show-output` on Linux. With the same 256 queued obligations, individual retirement passed 4,059,136 bytes and 256 sync requests to the redb backend. Pages of 16 passed 254,976 bytes and 16 sync requests on ARM64 Linux. Both reopened with an empty backlog. These are backend calls during retirement only. They exclude queue insertion, payload traffic, startup and shutdown, and cannot establish physical device write amplification.
