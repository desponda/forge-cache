# Guest CAS load across interchangeable frontends

The historical [guest scale sweep](../../../../docs/GUEST_SCALE.md)
reached 27.7% of linear growth at 12 owners in the drop-free repeat.
Those guests shared one physical host, one router and a two-lane client.
The fixed corpus and closed-loop client leave at least three plausible
limits: client generation and verification, router forwarding, and shared
host or owner resources. The repeat also used a different service build
from the original. The historical runs do not distinguish those causes.

Hypothesis for a matched follow-up: if client worker count has stopped
improving verified throughput, multiple interchangeable frontends may
improve throughput at the same latency and refusal budget when one
frontend is the bottleneck. If routing width adds little, inspect owner
utilization and shared host and bridge counters before attributing the
plateau to storage.

## Run the read-only diagnostic

Use Linux with isolated, supervised loopback listeners. Seed the entire
deterministic range once through the enrolled authority with
`guest-load scale seed AUTHORITY_PORT FIRST COUNT 1`. Verify it before
measurement and keep the owners and committed generation fixed. For a
single-host control, use the [cluster edge topology](../../../../docs/EDGE_LOAD.md)
with one authority and 1, 2 or 4 identical edge listeners. Use separate
warmed trials for direct authority and one edge. Compare one edge with
two and four edges to isolate routing width from the authority/edge
change. Keep service flags and per-process resource limits fixed.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example guest-load
load=native/service/target/release/examples/guest-load
"$load" route verify 19001 0 512 8 4
"$load" route verify 19001,19002 0 512 8 4
"$load" route verify 19001,19002,19003,19004 0 512 8 4
```

Substitute the actual frontend ports. Every listener must serve the
same pinned CAS through IPv4 loopback, with one unchanged owner
placement. A normal `cluster-edge` is a loopback control. The guest
lab's fixed-link `guest-router` command serves a single router per
guest and provides no equivalent extra guest frontend listeners. Use
that router as a one-port control in that environment.

The only generated operation is a `BatchReadBlobs` call for up to 16
distinct blobs of 128 KiB. Lanes divide evenly among 1–4 ports and
retain a separate channel per lane. After every connection succeeds,
each lane has one reserved first batch. The next unassigned batch goes
to whichever lane is ready, including when another endpoint is slow.
The range must span at least one batch per lane. Each lane holds at
most one batch and waits for exact status, digest, size and byte
verification before recording it or claiming another. Up to four
client CPU workers prepare or validate batches. The first failure
stops new claims. In-flight work can finish and failed batches are
never retried. Connection setup has a five-second limit, individual
RPCs have a 30-second limit and the phase is capped at 30 minutes,
plus at most one bounded CPU batch per active worker already running.

The `guest-load-routing-v1` report includes connection time, phase
elapsed time, verified throughput and nearest-rank p50/p95/p99 for
successful RPCs overall and at each endpoint. It counts failures and
shows per-endpoint completed-item skew. Every endpoint rate uses the
common phase interval. Worker time and CPU admission wait are summed
across batches and may exceed elapsed time. RPC latency excludes the
separately timed preparation and verification. The digest modulo-four
counts describe the completed corpus and are independent of actual
server shard ownership. A failed run emits a diagnostic report and
exits nonzero.

## Repeatable comparisons

1. Run matching `headroom local` and one-port `route verify` controls.
   Sweep CPU workers at fixed lanes, then sweep lanes while holding
   endpoint width at one. Record client CPU ticks, RSS, admission wait,
   rates and tails. The local control estimates the cost of generation
   and verification with copied replies and excludes transport.
2. Fix the corpus, lane count, CPU worker budget, transport settings and
   owners. Rotate 1/2/4-endpoint order across paired repeats and use the
   same warmup sequence for every case. Each measured invocation opens
   new connections. Record the build fingerprints, elapsed phase and
   endpoint item skew alongside per-process and host CPU/RSS and
   synchronized guest block and link counters. Keep dropped bridge
   packets and failed runs visible.
3. Predeclare p99 and refusal budgets. A throughput gain with no fall in
   correctness under the same budgets suggests a routing limit in this
   isolated fixture. Qualify independent hosts, sustained traffic,
   recovery and physical storage overhead before closing the
   [production gates](../../../../docs/PRODUCTION.md#evidence-required-before-release).

Keep these measurements separate from the existing scale and headroom
series. Routing varies per-endpoint scheduling and has a separate
workload version. It is a probe for a shared-host bottleneck, not an
independent-host capacity result.
