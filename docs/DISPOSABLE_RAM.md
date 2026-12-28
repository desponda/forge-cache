# Hot reads with a single payload copy

A fixed edge, live edge or router can serve repeated downloads without another
owner request. Follow the [operator guide](ROUTER_RAM.md#disposable-one-copy-router-and-edge)
to set the per-process budget. Leave RAM off if removing an object
from an owner must immediately prevent downloads. The edge still
requires direct owner evidence for each action hit. On a live edge,
reads can populate the same cache from the current owner or an
eligible historical owner, including an intermediate placement. Large layouts retain the 4 MiB per-object RAM limit.
The paired workload covers three standard frontends. The rolling arm binds
two roots and directs traffic to one live edge. It holds placement constant
so a change in routing cannot mask the cost of the admission policy.

## Paired hot-read trial

Run from the repository root on unprivileged Linux with Bash 4.4 or newer,
GNU coreutils and cached locked Cargo dependencies. Use a new private
scratch directory and ten free loopback ports. The default range is
19000–19009. Supply a different base port as the last argument if needed.

```sh
set -eu
cargo build --locked --release --manifest-path native/service/Cargo.toml \
  --target-dir "$PWD/native/service/target" \
  --bin forge-service --example router-hot
SCRATCH="$HOME/forge-hot-read-scratch-$$"
mkdir -m 700 "$SCRATCH"
SERVICE="$PWD/native/service/target/release/forge-service"
DRIVER="$PWD/native/service/target/release/examples/router-hot"
bash test/disposable-cache/hot-reads.sh "$SERVICE" "$DRIVER" "$SCRATCH" router
bash test/disposable-cache/hot-reads.sh "$SERVICE" "$DRIVER" "$SCRATCH" edge
bash test/disposable-cache/hot-reads.sh "$SERVICE" "$DRIVER" "$SCRATCH" rolling
```

The wrapper starts separate RAM-off and RAM-on fixtures and invokes
`router-hot OFF_PORT ON_PORT 2 --owners OFF_OWNER_METRICS ON_OWNER_METRICS`.
The enabled arm uses 2 MiB, second-hit admission and coalescing off. The
driver seeds eight 128 KiB objects, warms outside timed cells, alternates
two pairs, and measures 4- and 16-client full reads, 4 KiB ranges and
four-item batches. It checks returned bytes and owner-side origin plus joined
ByteStream counts and batch-RPC deltas.
The emitted cell rows include verified throughput and latency, integrity
failures and capacity refusals. Inspect `valid_measurement` and keep
refusals separate from latency percentiles. Owner RPC counts are not device
read counts. This healthy-owner hot-set trial does not measure outage
behavior, cold-cache savings, mixed writes, sustained load or independent
machines. Preserve the printed evidence directory for review.

## Results

### Rolling edge

With 16 clients and RAM disabled, the live edge refused 20,318 of
24,576 calls under immediate admission. The [bounded queues](READ_PRESSURE.md)
reduced that count to one. Batch latency among successful calls rose
because callers could wait for a slot. With four clients both policies
served every request and immediate admission had higher goodput.

| Clients | RAM | Admission | Calls | Verified | Refused | MiB/s | Batch p99 ms |
|---:|---|---|---:|---:|---:|---:|---:|
| 4 | off | immediate | 6,144 | 6,144 | 0 | 685 | 3.47 |
| 4 | off | queued | 6,144 | 6,144 | 0 | 657 | 3.66 |
| 4 | on | immediate | 6,144 | 6,144 | 0 | 2,125 | 1.37 |
| 4 | on | queued | 6,144 | 6,144 | 0 | 2,055 | 1.42 |
| 16 | off | immediate | 24,576 | 4,258 | 20,318 | 520 | 6.26 |
| 16 | off | queued | 24,576 | 24,575 | 1 | 734 | 10.68 |
| 16 | on | immediate | 24,576 | 24,576 | 0 | 2,333 | 5.38 |
| 16 | on | queued | 24,576 | 24,576 | 0 | 2,208 | 5.84 |

Run the `rolling` command above in four fresh Linux guests. Build the
service from `64365fb1`, `18fc24bd`, `18fc24bd`, then `64365fb1`.
Use the same driver and script for all runs. These [96 measured cells](../test/disposable-cache/rolling-hot-reads.csv)
came from separate ARM64 guest boots on one physical machine. One guest
failed during setup before trial 3 and was replaced before measurement.
The corpus, script and release driver were identical across runs.
No cell reported a byte mismatch. All timed RAM-on owner counters were
zero after warm-up. This result covers a fully resident 1 MiB corpus on
one owner and does not estimate a production hit rate.

Each row divides verified bytes by total elapsed time across all three
request types. Batch p99 is the mean of four per-cell percentiles of
successful batch calls. A refused call contributes no bytes or latency
sample. Time spent on refusals still counts against goodput. This
closed-loop run does not predict latency at a fixed arrival rate.

### Historical results with immediate admission

These measurements predate [bounded public read admission](READ_PRESSURE.md).
The current standard frontends can wait up to 50 ms before decoding a read.
Compare capacity refusals and latency under the same policy.

Four Linux arm64 guests on one physical host ran release binaries from
`bc2bccf5`. Runs r3 and r4 used the router with a local action index.
Runs e3 and e4 used the edge with two action stores. Each arm accessed
one CAS owner. Each role ran four paired comparisons. The first run
of each role shared the host with other work. In the second runs the
roles ran consecutively. The [cell results](../test/disposable-cache/hot-reads.csv)
include individual timings and owner counts. Goodput divides verified
bytes by elapsed seconds across the four cells per arm. p99 is the
arithmetic mean of successful-call p99 values, in milliseconds. At
16 clients many RAM-off attempts failed before they could add a sample
to that percentile.

| Role | Clients | Read | Off MiB/s | On MiB/s | Off p99 ms | On p99 ms | Off refused | On refused | Calls per arm |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| Router | 4 | Full | 602 | 2,111 | 1.407 | 0.420 | 0 | 0 | 2,048 |
| Router | 4 | Range | 27 | 218 | 0.950 | 0.134 | 0 | 0 | 2,048 |
| Router | 4 | Batch | 911 | 2,285 | 3.420 | 1.452 | 0 | 0 | 2,048 |
| Router | 16 | Full | 607 | 2,266 | 3.163 | 1.493 | 6,181 | 0 | 8,192 |
| Router | 16 | Range | 24 | 344 | 2.406 | 0.419 | 6,698 | 0 | 8,192 |
| Router | 16 | Batch | 750 | 2,455 | 6.130 | 5.409 | 7,359 | 0 | 8,192 |
| Edge | 4 | Full | 606 | 2,102 | 1.389 | 0.454 | 0 | 0 | 2,048 |
| Edge | 4 | Range | 26 | 204 | 0.923 | 0.181 | 0 | 0 | 2,048 |
| Edge | 4 | Batch | 889 | 2,316 | 3.572 | 1.379 | 0 | 0 | 2,048 |
| Edge | 16 | Full | 604 | 2,263 | 3.112 | 1.529 | 6,271 | 0 | 8,192 |
| Edge | 16 | Range | 24 | 277 | 2.675 | 0.459 | 6,662 | 0 | 8,192 |
| Edge | 16 | Batch | 760 | 2,425 | 6.727 | 5.801 | 7,286 | 0 | 8,192 |

Every RAM-on cell completed and all timed owner origin, joined and
batch counts were zero. The owners did receive warm-up requests.
With RAM disabled those three counters summed to 10,482 verified
router calls and 10,501 verified edge calls. No integrity check
failed. The small corpus fits entirely in RAM. This result gives
no hit-rate estimate for a larger production working set.

An earlier exploratory router run used weaker aggregate checks.
The Rust driver now verifies each arm's warm-up and timed deltas
before accepting a result. Compare versions only with the same
admission settings and driver. Repeat with multiple owners, a
partially hot corpus and competing transfers before extrapolating.

## Manual ARM64 warm-dispatch comparison

From the exact trial branch, dispatch the existing workflow explicitly:

```sh
gh workflow run verify.yml --repo desponda/forge-cache \
  --ref warm-read-linux-fixed --field warm_dispatch_benchmark=true
```

Check the workflow run's branch and head before using its results. On this
branch the opt-in runs one standard ARM64 Linux job. The default remains
ordinary verification. Keep this fixed-revision adapter on the trial branch.

Run locally only from the same clean trial checkout on an idle, unprivileged
ARM64 Linux worker with stable Rust, Bash, Python 3, jq and GNU tools,
including GNU time:

```sh
bash scripts/benchmark-warm-dispatch.sh
```

Both arms use identical bin-only release commands, locked dependencies and
one toolchain. The service compiles protobuf descriptors with the locked
Rust implementation. The shared driver builds separately. The script
records the compiler version, matched Cargo feature receipt, and binary
and fixture hashes. It runs the rolling fixture base, candidate, candidate,
base with fresh scratch and the same loopback ports.

Stage watchdogs stop the dedicated process session and allow up to 45 seconds
for teardown, including nested driver groups. Scratch monitoring checks
6 GiB of sampled private allocation and a 3 GiB free-space reserve. The
monitor is sampled, so leave room for allocation between checks. The
hosted job has a 55-minute deadline.

Require the final comparison completion marker and keep all 96 cell rows. Compare corresponding RAM-on batch p99 at each
client count and check verified bytes, refusals, goodput and zero timed
owner requests. Use RAM-off as the owner-path control. The resource
record is whole-fixture user and system CPU plus GNU time's process RSS
high-water value. It includes warm-up, both RAM settings and the driver.
It cannot establish per-cell costs or total concurrent peak memory.
The fixed workload does not exercise partially resident batches.
