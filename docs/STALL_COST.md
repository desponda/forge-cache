# Repair cost with one connected stalled owner

`repair-stall-cost-v1` measures how a connected stall affects another group on the same repair page. Run from a clean Linux checkout with cached dependencies and procfs available.

## Run a paired comparison

Build the driver once and build both service revisions in release mode. Use the driver sources at `eca5112` or the identical sources in the integrated checkout. Use `14c9cea` for the serial baseline and `eb0921d` for the integrated scheduler below. Keep the driver executable fixed across the two services.

```sh
CARGO_BUILD_JOBS=1 cargo build --release --locked --offline \
  --manifest-path native/service/Cargo.toml --target-dir native/service/target \
  --bin forge-service --example stall-cost
bin="$PWD/native/service/target/release"
bench="$bin/examples/stall-cost"
TMPDIR="$scratch" timeout 40s "$bench" "$service" > "$report"
```

Set `scratch` to a private directory on the filesystem under test, `service` to the absolute path of the selected release binary, and `report` to a fresh per-trial output path. The local reference setup uses a 2 GiB tmpfs. Build each service with the same lockfile workflow, toolchain, target and release profile. Use separate build outputs or copy each executable to a distinct path before building the other revision.

Run six or more pairs with alternating order. Before running the pairs, record both full service commit IDs and the driver commit, `sha256sum` for both services and the driver, `rustc -Vv`, the target triple, kernel, CPU count, RAM and filesystem. Keep the exit status and raw output for every trial. The driver emits the fixture fingerprint. The run record binds that output to the binaries. Compare timing only for trials with the expected gate and ledger verdict, and report failures alongside the timing. Match the fixture SHA-256, 16 committed completions, exact reopened contents and zero reopened debt.

## Fixture

Two three-member groups each start with eight deterministic 64 KiB CAS objects on their first two owners. The third owner in each group starts empty. The authority's real repair queue is seeded offline with one sorted 16-entry page totaling 1 MiB of pending logical data. The first row belongs to group 0 and the rows then alternate by group. Startup uses the enrolled layout and store identities.

Only group 0's first owner sits behind a pinned gRPC relay. The relay accepts the first repair read for the first page key, holds the response for at least 1,500 ms, then passes the request to the original owner. All healthy-group traffic goes directly to real owners on IPv4 loopback. The relay holds a live accepted RPC, and the fixture uses no process pauses or external services. The report records the observed gate duration so a scheduler or platform delay remains visible.

## Measurement

The gate's arrival is time zero. The fixture polls at 10 ms intervals for the first healthy-group copy, verifies its complete payload digest on the recovering owner, and separately observes the authority's first committed repair-completion metric for that group. The completion counter only advances after durable debt retirement. A copy can become visible earlier, especially when a scheduler retires a page together. The report records both times and whether the first observed commitment preceded gate release. The benchmark records this outcome for both schedulers. The separate `repair_stall` test requires committed progress while the unrelated peer remains held.

After eight committed completions per group, stop the children and reopen the authority and all six owner stores. Require an empty durable queue, exact fixture bytes on their assigned owners, absence on the other group and a successful audit. Startup, gate hold and overall trial have bounded deadlines. The process helper preserves scratch storage if it cannot reap a child. The fixture uses 8 MiB payload, 64 object and 1,024 part limits per store.

The report includes router user and system CPU ticks between readiness and final observed retirement plus observed lifetime high-water RSS. Polling makes the two completion times upper bounds and adds local observation traffic. This single page on one host measures head-of-line delay. It does not isolate throughput under sustained submissions or measure persistent device cost, multi-host repair, or the maximum number of active repair jobs.

## Initial serial baseline

Three separate release runs at `14c9cea` used fresh four-vCPU ARM64 Linux guests on one physical host with a 2 GiB tmpfs. Fixture SHA-256 was `4397a0537e86546cdb723ddad0b9ab3d771c4a93dfe033b026ed7725e33fdcf4`. Both groups committed all eight repairs in every run. The reopened queue was empty and all six stores passed the byte and audit checks.

| Trial | Gate hold | First verified healthy copy | First committed healthy completion | Router CPU ticks, user + system | Observed router HWM |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,502.04 ms | 1,529.49 ms | 1,998.66 ms | 1 + 1 | 8,648 KiB |
| 2 | 1,504.10 ms | 1,530.04 ms | 2,046.60 ms | 1 + 1 | 8,384 KiB |
| 3 | 1,501.47 ms | 1,521.55 ms | 2,047.35 ms | 1 + 1 | 8,684 KiB |

In all three runs the unrelated group produced its first verified copy after the held response was released. Its first observed retirement coincided with the full page drain. These measurements establish the baseline for a scheduler with a bounded second job.

## Six local pairs before the final helper refinement

Six alternating pairs on four-vCPU ARM64 Linux 7.3.9 used the same fixture
fingerprint shown above. The saved output labels the services `base` and
`next` and predates the final `8ecb527` helper refinement. It preserves the
order and trial rows, while binary hashes and the complete build identity
are absent from that output. Treat the table as development evidence for the
serial and concurrent scheduler shapes. The later paired replay below records the integrated scheduler separately.

| Per-trial observation, median (min–max) | Serial baseline | Development candidate |
| --- | ---: | ---: |
| Gate hold, ms | 1,502.5 (1,501.1–1,505.8) | 1,502.9 (1,501.0–1,506.1) |
| First verified copy in the healthy group, ms | 1,535.1 (1,529.8–1,544.1) | 125.0 (119.8–129.1) |
| First observed committed completion in the healthy group, ms | 2,009.1 (1,993.0–2,063.9) | 251.2 (237.1–260.0) |
| Full observed drain, ms | 2,009.1 (1,993.0–2,063.9) | 1,952.3 (1,920.6–1,969.8) |
| Router CPU ticks after readiness, user plus system | 5 (1–6) | 5.5 (4–7) |
| Observed router lifetime RSS high-water mark, KiB | 8,496 (8,444–8,724) | 8,508 (8,324–8,632) |

All 12 trials reported eight committed repairs per group and zero reopened
debt after exact byte checks on all six stores. Six candidate trials
observed a committed healthy-group repair before gate release. The serial
baseline observed none. The candidate's median paired savings were
1,414 ms for the first verified copy, 1,760 ms for the first observed
commitment and 79 ms for full drain.

The RSS ranges overlap. The sample covers the authority through observed
drain and excludes owners, the driver and the relay. It cannot resolve the
maximum repair-buffer cost or establish a whole-fixture memory bound.
CPU ticks are too coarse to quantify small differences in these short runs.
Keep the single-host tmpfs result separate from persistent-volume durability
and independent-host availability. The next comparison needs sustained
writes on persistent storage, per-device write and flush measurements, and
exact recovery of acknowledged content after an owner or authority loss.

## Replay after helper admission and retirement changes

Six alternating pairs ran on Linux 7.3.9 ARM64, four vCPUs, 4 GiB RAM
and 2 GiB tmpfs. Both services and the driver used Rust 1.101.0
(4fe83d837) targeting aarch64-unknown-linux-musl in release mode.
Use service `14c9cea` as the baseline and service and driver `eb0921d`
as the candidate. That candidate includes the retry after a missed permit
and allows a primary result to commit while the helper is still waiting.

| Median across six trials (ms) | Serial | Integrated |
| --- | ---: | ---: |
| First verified copy in the healthy group | 1,528.43 | 124.93 |
| First observed durable completion in the healthy group | 2,032.59 | 244.62 |
| Full observed drain | 2,032.59 | 1,920.66 |

Every trial finished with eight commits per group and zero reopened
obligations. The healthy group committed during the hold in all six
candidate runs and none of the baseline runs. The fixed delay dominates
the full drain. This measures progress in the other group on a single
page. It does not establish throughput under a sustained backlog.

Recorded SHA-256 of the release files, in service baseline, service
candidate and driver order.

```text
58db6ecce83f8e07e36f0ecfcd617ff0e13fd235c5223ab9317031fd2b69d137
283eda47de5077483e45665be9a43279d2faaf3d8118a128b358fb2e756734e8
0afdc473fb55b56af77abfcb3eefcc383048a72feef64bea7a506bc332de1aa9
```
