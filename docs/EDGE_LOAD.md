# Cluster edge load

Run this fixture on Linux with a `forge-service` build that supports
`cluster-edge`. It starts fresh loopback owners and an authority router that
enrolls the placement. The fixture then starts each edge with
`cluster-edge ACTION_DIR 0 AUTHORITY_PORT` against the same action directory
and the live authority. The router control sends all traffic directly to the
authority. The edge trials distribute clients across 1, 2, or 4 edge
listeners and keep the authority live for action lookups.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example edge-load

service=native/service/target/release/forge-service
bench=native/service/target/release/examples/edge-load
"$bench" "$service" --quick --groups=1
"$bench" "$service" --groups=2 --repeats=6 > edge-load.jsonl
```

Use `--router-only` for a single-router control without an edge-capable binary.
Use `--parallel` or `--read-fallback` to apply the same setting to the authority
and every edge. The default leaves both opt-ins disabled. Every run uses
strict replica acknowledgement. The example sets process options explicitly
and clears inherited service settings. Use a separate invocation for each
set of options and group count.

## Workload

Eight independent HTTP/2 channels are distributed round robin across the
active listeners. Each lane has one outstanding operation. Setup seeds one
64 KiB object and its action result per lane through the authority. Each
client channel warms with a verified read and action lookup before timing.

A cycle issues four calls in order.

1. Write a new deterministic 64 KiB object over ByteStream and check the
   acknowledged length.
2. Read it back over the same channel and verify every byte, including the
   exact length and successful end of stream.
3. Read the lane's seeded object with the same byte verification.
4. Fetch the seeded action and compare the complete result with the fixture.

Each case uses the same generated data and ordered calls for each lane. Lanes
advance independently as their replies complete. The quick profile runs two
cycles per lane for 64 calls. The regular profile runs 32 cycles per lane for
1,024 calls. Each repeat alternates the order of router and edge counts, and
each case allocates fresh private stores. A trial gets two minutes including
setup and reaping. The fixture handles interruption by dropping its supervised
children and explicitly reaps all children on success.

## Reading the JSONL

Each row records the binary and workload SHA-256, fixture parameters, host
metadata, and whether the trial passed. Record the tested source commit,
build profile, temp filesystem, and any host contention alongside the raw
results. Compare medians and ranges across matching repeats.

- Throughput counts verified calls and logical CAS bytes over the entire
  measured interval. CAS throughput includes uploaded and downloaded bytes.
  A failed call adds no verified bytes.
- Overall, per-endpoint, and per-operation latency use nearest-rank p50, p95,
  and p99 for all attempted calls. Timings include client-side verification.
  Endpoint reports use the same elapsed interval as the combined report.
  This times requests at client-facing listeners. Internal owner and authority
  RPC timing is outside the fixture.
- RPC errors are counted by code. Length and byte mismatches are data loss.
  Up to eight example errors per trial include the operation and
  gRPC message. Setup and trial timeout failures appear as failed rows with
  a diagnostic. Any failing trial makes the command exit nonzero.
- Linux RSS records the client, authority, every edge, and every owner before
  and after timing and at a target 25 ms interval. The total peak is the
  maximum of per-sample process sums. Process readings within a sample are
  taken sequentially. Summed RSS counts shared pages once per process and can
  miss brief peaks.

The quick run checks that the fixture works. The comparison measures
closed-loop traffic on one host with shared owners and an active action
authority. Authority failure, port reuse, placement pinning, open-loop load,
and cross-host scaling require separate verification.

## Two-group local run

The Linux 7.3.9 ARM64 VM had four virtual CPUs, 4 GiB and tmpfs. Rust 1.101.0 built the release executables. The first six-repeat run refused 145 action lookups at the single edge (21, 32, 19, 22, 13 and 38 per trial). Eight admitted unary requests could converge on four outbound slots. Edge action forwarding now waits up to 100 ms for one of the same slots. Requests can still fail under overload.

The regular two-group command above with both opt-ins disabled then verified all 24,576 calls. Release executable SHA-256 was `845a3068bfe41a177308ccbb56eeead3606cdc45c2629c441ae9408e30a146a9`. Rates and p99 are medians across six trials. RSS is the largest observed sum across all processes including clients.

| Endpoints | Calls/s | Range | p99 ms | Peak KiB |
| --- | ---: | ---: | ---: | ---: |
| Direct authority | 3744 | 3293–3821 | 4.44 | 71300 |
| One edge | 3810 | 3366–3908 | 4.84 | 77760 |
| Two edges | 4459 | 4397–4546 | 4.79 | 83980 |
| Four edges | 4431 | 4357–4527 | 4.98 | 94060 |

Two edges improved median throughput by 19% over direct routing at higher p99 and memory cost. Four edges added memory without a throughput gain. The fixed eight-client workload cannot identify a saturation point or establish the production scale-out target.
