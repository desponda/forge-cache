# BatchReadBlobs group width and duplicate load

`readwidth-load` compares a single release service binary with
`FORGE_CLUSTER_PARALLEL` set to `0` and `1`. Use a binary with the opt-in
BatchReadBlobs group dispatch and duplicate handling to measure that change.
The same fixture also runs against a compatible baseline binary.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example readwidth-load
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example readwidth-load
service=native/service/target/release/forge-service
bench=native/service/target/release/examples/readwidth-load
"$bench" "$service" --quick
"$bench" "$service" > readwidth-load.jsonl
"$bench" "$service" --on-first > readwidth-load-reversed.jsonl
```

Run on Linux with procfs and cached build dependencies. The fixture binds
only IPv4 loopback and uses private disposable directories under `TMPDIR`.
At most one router and twelve owners run at once. The full invocation has
a 55-second deadline. Each measured phase has eight seconds including its
channel warmup, and each RPC has four seconds. Child supervision bounds
startup and reaping and handles interruption.

## Workload

The matrix covers one, two, and four shard groups, with three standard owners
per group. Each topology seeds and verifies the same data directly on its
assigned owners. Both flag positions use those same owners and start fresh
routers at strict replication settings. Repeat on the same host and
alternate which flag position runs first. Record the Git revision, build
profile, filesystem, and host contention alongside the raw JSONL.

Each request has 32 items shuffled across four placement buckets. Each
bucket contributes six hits and two misses. The unique trace has 32 distinct
digests. In the repeated trace each bucket has two distinct hit digests
repeated three times each and one absent digest repeated twice. Both traces
request the same item count and verified response bytes. The timed hit
payload is 32 KiB, or 8 KiB in quick mode. Before timing, a separate request
also checks that a hit, the same hash with a different length, and the
original hit preserve their individual results.

Each phase uses one or eight independent channels, with one outstanding
request per client. Warmup verifies one batch on each channel. The measured
phase uses 32 total requests, or eight in quick mode, assigned by trace
index. Both flag positions use the same deterministic request order,
client count, data, and phase schedule.

## Reading the results

The workload record contains the binary and trace fingerprints, profile, and
host information. Each of the 24 trial rows includes group count, client
count, flag position, and trace shape.

- The oracle checks every response in request order, including repeated
  positions, full digest and size, status, compressor, and exact bytes.
  Absent items must return `NotFound` with an empty body.
- An RPC-level `ResourceExhausted` is a refusal. A reply containing refused
  items is also a refused batch after all its other items pass verification.
  The report counts refused items in these replies separately. Other
  errors, incorrect responses, incomplete phases, and phases with zero
  verified calls fail the run.
- Compare verified calls, digests, and logical payload per second at the
  observed refusal rate. Latency uses nearest-rank p50, p95, and p99 for
  all attempts and for verified replies separately. These short trials give
  limited p99 resolution. Warmup and memory sampling fall outside timing.
- Linux samples router, owner, and client RSS and lifetime high water before
  and after each phase. Summed RSS counts shared pages once per process and
  the endpoint samples can miss brief peaks. Owner high-water marks span
  both routers in a topology. Router high water starts with each fresh
  router and spans its four phases.

Compare matching cases using medians and ranges across repeated invocations.
The fixture measures healthy, closed-loop traffic. Replica fallback, slow
transport, sustained queue pressure, and restart recovery require separate
verification.

## Paired local results

On ARM64 Linux 7.3.9 with four virtual CPUs, tmpfs and Rust 1.101.0, run the regular workload four times alternating default order and `--on-first`. The integrated release binary SHA-256 starts with `b1ce7b1a6f1d`. Each cell lists flag off then on. Rates show median (minimum–maximum) verified calls per second across four runs. Other columns show medians. Each phase attempted 32 calls, so p99 is the highest verified latency. Router high water spans all phases up to that observation.

| Groups | Clients | Shape | Verified/s | Refused | Verified p99 ms | High water KiB |
| ---: | ---: | --- | --- | ---: | ---: | ---: |
| 1 | 1 | unique | 233 (225–243) → 235 (212–246) | 0 → 0 | 4.59 → 4.62 | 8596 → 8570 |
| 1 | 1 | repeated | 236 (196–246) → 491 (430–511) | 0 → 0 | 4.73 → 2.25 | 11374 → 14218 |
| 1 | 8 | unique | 498 (442–550) → 566 (539–587) | 16 → 0 | 9.67 → 18.67 | 11374 → 14218 |
| 1 | 8 | repeated | 518 (496–551) → 1138 (1138–1303) | 16 → 0 | 9.75 → 9.64 | 11456 → 14218 |
| 2 | 1 | unique | 215 (186–229) → 288 (278–297) | 0 → 0 | 5.67 → 4.12 | 8848 → 9022 |
| 2 | 1 | repeated | 221 (197–232) → 561 (534–567) | 0 → 0 | 4.94 → 2.11 | 11598 → 14704 |
| 2 | 8 | unique | 497 (486–534) → 546 (482–591) | 16 → 0 | 9.12 → 20.07 | 11598 → 14704 |
| 2 | 8 | repeated | 484 (467–522) → 1168 (1132–1233) | 16 → 0 | 9.69 → 10.35 | 11862 → 14704 |
| 4 | 1 | unique | 198 (165–206) → 261 (226–276) | 0 → 0 | 5.39 → 4.23 | 9136 → 9280 |
| 4 | 1 | repeated | 198 (152–208) → 455 (405–492) | 0 → 0 | 5.88 → 2.67 | 12140 → 14392 |
| 4 | 8 | unique | 421 (411–482) → 506 (423–528) | 16 → 0 | 10.61 → 20.41 | 12140 → 14392 |
| 4 | 8 | repeated | 472 (447–488) → 961 (859–1018) | 16 → 0 | 10.04 → 12.23 | 12242 → 14392 |

All 1,536 opt-in calls verified. The serial profile refused 384 of 1,536 calls. Repeated-key throughput more than doubled in all cases. With four groups and eight clients, unique-key verified p99 rose from 10.61 to 20.41 ms. The two profiles served different numbers of concurrent calls. Higher router memory and longer waits under contention warrant mixed-workload tests. The option changes admission, duplicate handling and group scheduling together, so these measurements do not isolate any one effect.
