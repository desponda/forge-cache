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
