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
