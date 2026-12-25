# Repair cost with one connected stalled owner

`repair-stall-cost-v1` measures whether one delayed repair holds up another group on the same repair page. Build the benchmark and service in release mode on Linux with dependencies cached.

```sh
CARGO_BUILD_JOBS=1 cargo build --release --locked --offline \
  --manifest-path native/service/Cargo.toml --bin forge-service --example stall-cost
bin=native/service/target/release
TMPDIR=/dev/shm timeout 40s "$bin/stall-cost" "$bin/forge-service" > stall-cost.json
```

For a revision comparison, run the same benchmark executable against separately built service binaries. Alternate revision order, retain each raw report, and record the revisions, binary hashes, host and filesystem. Require the same fixture SHA-256, verified contents, 16 committed completions and zero reopened debt before comparing clocks. Keep the baseline and candidate samples separate. A 2 GiB tmpfs is sufficient for the reference setup.

## Fixture

Two three-member groups each start with eight deterministic 64 KiB CAS objects on their first two owners. The third owner in each group starts empty. The authority's real repair queue is seeded offline with one sorted 16-entry page totaling 1 MiB of pending logical data. The first row belongs to group 0 and the rows then alternate by group. Startup uses the enrolled layout and store identities.

Only group 0's first owner sits behind a pinned gRPC relay. The relay accepts the first repair read for the first page key, holds the response for at least 1,500 ms, then passes the request to the original owner. All healthy-group traffic goes directly to real owners on IPv4 loopback. The relay holds a live accepted RPC, and the fixture uses no process pauses or external services. The report records the observed gate duration so a scheduler or platform delay remains visible.

## Measurement

The gate's arrival is time zero. The fixture polls at 10 ms intervals for the first healthy-group copy, verifies its complete payload digest on the recovering owner, and separately observes the authority's first committed repair-completion metric for that group. The completion counter only advances after durable debt retirement. A copy can become visible earlier, especially when a scheduler retires a page together. The report records both times and whether committed completion occurred while the gate was held. The benchmark checks progress without asserting one revision's expected timing.

After eight committed completions per group, stop the children and reopen the authority and all six owner stores. Require an empty durable queue, exact fixture bytes on their assigned owners, absence on the other group and a successful audit. Startup, gate hold and overall trial have bounded deadlines. The process helper preserves scratch storage if it cannot reap a child. The fixture uses 8 MiB payload, 64 object and 1,024 part limits per store.

The report includes router user and system CPU ticks between readiness and final observed retirement plus observed lifetime high-water RSS. Polling makes the two completion times upper bounds and adds local observation traffic. This single page on one host measures head-of-line delay. It does not isolate throughput under sustained submissions or measure persistent device cost, multi-host repair, or the maximum number of active repair jobs.

## Baseline

Three release runs at `14c9cea` used fresh four-CPU ARM64 Linux guests and a 2 GiB tmpfs. Fixture SHA-256 was `4397a0537e86546cdb723ddad0b9ab3d771c4a93dfe033b026ed7725e33fdcf4`. Both groups committed all eight repairs in every run. The reopened queue was empty and all six stores passed the byte and audit checks.

| Trial | Gate hold | First verified healthy copy | First committed healthy completion | Router CPU ticks, user + system | Observed router HWM |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,502.04 ms | 1,529.49 ms | 1,998.66 ms | 1 + 1 | 8,648 KiB |
| 2 | 1,504.10 ms | 1,530.04 ms | 2,046.60 ms | 1 + 1 | 8,384 KiB |
| 3 | 1,501.47 ms | 1,521.55 ms | 2,047.35 ms | 1 + 1 | 8,684 KiB |

In all three runs the unrelated group produced its first verified copy after the held response was released. Its first observed retirement coincided with the full page drain. These measurements establish the baseline for a scheduler with a bounded second job.
