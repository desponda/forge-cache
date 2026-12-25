# Guest scale sweep

This experiment ran the same deterministic 512-object corpus through one,
two and four three-owner groups. Each object is 128 KiB: 64 MiB of unique
input and 192 MiB of logical payload across three replicas. The maximum topology was
13 running guests (one router and 12 owners). These are measured guest
runs, not estimates from a scaling model. All guests shared one physical
host, so this is not evidence of multi-host scale, independent failure
domains or production durability.

## Workload and reproduction

The client sends batches of at most 16 objects. Seed uses one lane; reads
use two lanes and parallel replica calls. Each read run performs four full
64 MiB passes against one freshly started guest set: the first follows VM
and service startup, and the next three reuse those guests and stores.
Three read runs per topology rotate order across the one-, two- and
four-group cases. The audit opens each owner store directly, checks exact
bytes for that owner's placement, and requires empty `NOT_FOUND` replies
for objects placed elsewhere.

Build the guest tools from this checkout and its locked dependencies:

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example guest-load --example guest-summary \
  --example guest-usage --example disk-deltas --example guest-cost
```

On Linux, run the example tests with:

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --example guest-load --example guest-summary \
  --example guest-usage --example disk-deltas --example guest-cost
```

These fixtures use Linux procfs and the service storage module is gated to
Linux, so this combined command does not run on macOS.

`guest-load scale seed PORT FIRST COUNT CLIENTS` writes the deterministic
corpus. `guest-load scale verify PORT FIRST COUNT CLIENTS` re-reads and
checks it. Both print one JSON `guest-load-scale-v1` report. The in-process
tests cover lane partitioning, exact successful writes and reads, placement
counts, and a corrupted response that must fail without retrying. The
`guest-summary` example accepts evidence files for matched trials.
It derives the owner count from complete generation 1 health for the
ordered guest links. Each matched trial and pass requires exactly one
record for each of 3, 6 and 12 owners, sharing one workload, series,
service build and client build. E.g., use the following on the router
guest after all owners are ready.

```sh
guest-load scale seed 19000 0 512 1 > seed.json
forge-service guest-health /data/actions > health.json
guest-load scale verify 19000 0 512 2 > verify.json
```

Capture the router boot ID from `/proc/sys/kernel/random/boot_id`. For
each successful verify pass, save one `guest-scale-evidence-v1` JSON
object with all of these fields.

| Field | Captured value |
| --- | --- |
| `schema` | `guest-scale-evidence-v1` |
| `series` | One unique name for the comparison series |
| `serviceBuild`, `clientBuild` | Lowercase SHA-256 fingerprints of the exact `forge-service` and `guest-load` binaries run in that series |
| `source` | `capture` for a new run, or `legacy-log` when rebuilding envelopes from saved artifacts and logs |
| `trial`, `pass` | Positive trial number from the runner and pass number 1 through 4, in actual execution order |
| `routerBootId` | The router guest's boot ID |
| `health`, `verify` | JSON objects from the same router boot, full `guest-health` and the complete successful `scale verify` report for this pass |

A fresh guest trial needs a new router boot for each topology. All
passes of one topology within a trial use the same boot. Capture health
before the four passes and retain the complete log, supervision results
and host bridge counters. Store startup, the initial seed and its
readback, and the health check are outside the timed read passes. Each
`guest-load-scale-v1` pass measures wall time from before the lanes open
their connections through batch preparation, exact verification and lane
completion. The RPC percentiles measure the individual client calls and
exclude fixture generation and response validation. The checker validates
the bundle's internal consistency and relies on the runner for provenance.
Cost-linked passes also require the same ordered owner boot IDs within
each trial and topology. Standalone evidence, including legacy logs
without linked costs, verifies router boot continuity only.

```sh
guest-summary reports/trial1-pass2-3owners.json \
  reports/trial1-pass2-6owners.json reports/trial1-pass2-12owners.json
```

Supply additional evidence for more matched pairs in any order. Run
pass 1 in a separate summary from passes 2 through 4. The
`guest-summary-v2` result lists matched trial and pass numbers, build
fingerprints, paired throughput ratios and observed RPC p99. Bare
`guest-load-scale-v1` reports lack trial and topology evidence. To
summarize scale records carried in cost documents, pass three
`guest-cost` outputs as described below. Summarize those outputs
separately from standalone scale records.

## Guest protocol

Use one router and 3, 6 or 12 isolated owner guests. Record each guest
assignment and keep its ext4 volume and link fixed across boots. Use consecutive owner
ports from 19101, with link index `n = PORT - 19101`. The owner address is
`192.0.2.(2+4n)/30` and the router address on that link is
`192.0.2.(1+4n)/30`. Use a supervised process and a bounded readiness
wait for every owner and for the router.

1. Start each `forge-service guest-owner /data/store PORT` on a fresh owner
   volume. Start the router on its own volume with `FORGE_MIRROR_ACKS=3
   FORGE_CLUSTER_PARALLEL=1 forge-service guest-router /data/actions GROUPS`.
   Require complete `forge-service guest-health /data/actions` at
   generation 1. Run the seed and verify commands above, then stop all
   services cleanly and preserve the complete volume set.
2. In a fresh boot of that set, leave the router stopped and start
   `FORGE_REQUIRE_EXISTING_STORE=1 forge-service /data/store 19090` on each
   owner. Run `guest-load audit 19090 0 512 GROUP GROUPS` at each owner's
   loopback listener, with `GROUP` the zero-based index of its triple.
   Check assigned bytes and expected absences on every owner. Preserve
   the original seed volume set for the timing trials.
3. Start from the seed set for each of three trials per topology. Boot
   all guests and open the stores with `FORGE_REQUIRE_EXISTING_STORE=1`
   using the same link and service settings. Check full health. Run four
   successive `guest-load scale verify 19000 0 512 2` passes and save
   each complete JSON report. Rotate topology order by trial as
   `1/2/4`, `2/4/1` and `4/1/2`. Match reports by trial and pass
   position, with first-pass and repeated-pass summaries computed
   separately. Retain exit statuses, bridge counters and timing failures.

The recorded runner did not use the strict reopen flag for this fixed
scale sweep. The current procedure enables it to refuse missing store
state. Before each reopen, compare the mounted volume against the
recorded guest-to-volume assignment. A different initialized volume can
satisfy the startup check. Use the router's membership checks and the
separate exact-byte audit to verify the serving layout and corpus.

For the original VM runner, set `LAB_ROOT` to a fresh copy of the host
lab bundle and run its `compare.sh` from that directory. The script uses fixed output
directory names, so each pass needs a fresh bundle copy. The lab requires
a macOS host with Virtualization.framework, an ARM64 Linux kernel and
initrd, the prebuilt guest tools and disk-image tooling. This repository
does not contain those host assets or the complete launcher. The saved
measurements below therefore cannot be replayed from a clean checkout
alone; they can be independently checked from the per-guest logs and the
locked Rust example tests can be run from this checkout. The initial
145-character-truncated console summary is insufficient for field-level
review; retain complete guest logs and JSON outputs.

Each owner guest had a 640 MiB configured RAM floor and a 768 MiB ext4
virtual disk mounted with `noatime`; the router had 1.5 GiB RAM. The disk
images used uncached host attachment with full synchronization. The
userspace host bridge connected isolated guest links. These are virtual
guest settings and counters, not physical device measurements.

## Client headroom calibration

The separate `guest-load-headroom-v1` report measures client work for the
same deterministic corpus. Run matched local and routed checks on the
router guest with a quiet service and a seeded corpus. For each lane
count, repeat both commands with the same count and lane count while
varying the CPU worker limit independently.

```sh
guest-load headroom local 0 512 2 1
guest-load headroom verify 19000 0 512 2 1
guest-load headroom local 0 512 2 2
guest-load headroom verify 19000 0 512 2 2
```

The limit is eight lanes and up to four CPU workers, capped by the number
of lanes. Each lane prepares and checks one batch at a time. The local
mode builds an in-process reply and checks exact bytes without RPCs.
The routed mode verifies each received reply and reports attempted and
successful RPCs, p50/p95/p99 and failures without retries. In both modes
elapsed time includes preparation and verification. Worker-summed time
can exceed elapsed time. The report measures how long CPU workers and
RPCs are active, their overlap and CPU admission wait. Compare these with
throughput and tail latency to identify whether the generator could deliver
more load. Local generation and copied responses omit transport and server
work, and these comparisons alone cannot establish client spare capacity.

Use this mode to choose a client configuration for a future versioned
scale experiment. The saved sweep used two `scale verify` lanes.
`guest-summary` expects the original `guest-load-scale-v1` verify format.
The [routed read diagnostic](../native/service/examples/guest-load/ROUTING.md)
varies frontend count independently in a separate loopback workload.

## Seed and direct-owner audit

There are two saved seed/audit passes. Every seed passed all 32 write RPCs
and the follow-up routed verification. The direct audit passed on every
owner and verified 1,536 copies, or 201,326,592 exact payload bytes, for
each topology.

| Groups | Guests | Seed rate, first / repeat | Direct audit elapsed, first median / max | Direct audit elapsed, repeat median / max |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 4 | 22.27 / 22.00 MB/s | 450.2 / 452.8 ms | 451.4 / 453.0 ms |
| 2 | 7 | 15.56 / 15.73 MB/s | 353.2 / 368.3 ms | 332.5 / 344.3 ms |
| 4 | 13 | 9.97 / 9.85 MB/s | 279.8 / 294.7 ms | 279.4 / 307.5 ms |

Placement counts were 512 for one group, 237/275 for two groups, and
110/139/127/136 for four groups. Every count was present on all three
owners in that group. Audit JSON `totalBytes` is the requested corpus
size; for partial shards use `verifiedBytes` to count returned exact
payload. No seed or audit guest reported a failed RPC or nonzero exit.

## Read results and bridge drops

Rates use the 64 MiB of verified bytes in each pass. “First” is the first
full pass after fresh guest and service startup; “repeated” pools the
following three passes on each guest set. The first pass may still hit
cached data. The tables record two distinct historical series with
different service builds. Each row uses that series's original timings.

| Historical series | Service binary SHA-256 |
| --- | --- |
| Original, with bridge drops | `a982f050b9b7e40c75c928d8e2f777de9a6853b750d0a2afc7e7d274ff2fbdbf` |
| Repeat, with zero bridge drops | `ccc6828bdd36f3b51df1ae9c16245912b1d1b50d3cc744ea1167a9bf562a8784` |

The saved read-sweep client binary and the repeat bundle's client match
at `9a1e82b809fe9c5ccb43e79b85460d3b7b2d41f9b9fee822e7e0677094695abc`.
The original fingerprint comes from the per-run binaries and the repeat
fingerprint from the saved bundle whose runner copied binaries into
each trial. Complete router logs supply the boot ID, health and pass
order. The rotated host run labels supply trial IDs. These inputs
allow a `legacy-log` reconstruction for each series. The service-build
change prevents assigning timing differences to bridge drops alone.

| Run | Groups | First-pass rate median (range) | Repeated rate median / max |
| --- | ---: | ---: | ---: |
| Original | 1 | 168.15 (163.37–182.52) MB/s | 191.92 / 225.42 MB/s |
| Original | 2 | 134.14 (110.62–178.30) MB/s | 146.03 / 202.39 MB/s |
| Original | 4 | 114.37 (106.28–188.33) MB/s | 120.44 / 234.09 MB/s |
| Repeat | 1 | 172.50 (170.70–172.80) MB/s | 200.22 / 224.55 MB/s |
| Repeat | 2 | 186.11 (185.22–193.41) MB/s | 223.43 / 251.42 MB/s |
| Repeat | 4 | 178.95 (178.22–187.79) MB/s | 222.37 / 251.07 MB/s |

| Run | Groups | First-pass p99 median / max | Repeated-pass p99 median / max |
| --- | ---: | ---: | ---: |
| Original | 1 | 32.00 / 36.24 ms | 25.12 / 62.39 ms |
| Original | 2 | 31.98 / 47.75 ms | 32.16 / 66.27 ms |
| Original | 4 | 44.83 / 50.62 ms | 37.83 / 65.11 ms |
| Repeat | 1 | 36.62 / 38.54 ms | 22.58 / 28.18 ms |
| Repeat | 2 | 28.09 / 30.38 ms | 19.69 / 22.82 ms |
| Repeat | 4 | 32.46 / 33.14 ms | 19.09 / 21.17 ms |

Each p99 is based on 32 RPC samples for that pass. The original run's
host bridge logged these nonzero `dropped` counts:

| Triplet | 1 group | 2 groups | 4 groups |
| --- | ---: | ---: | ---: |
| t1 | 852 | 870 | 178 |
| t2 | 0 | 744 | 165 |
| t3 | 0 | 0 | 0 |

That is 2,809 bridge events in five of nine runs. The counter combines
short frames and failed nonblocking sends. All guest RPCs still passed,
but those five timing samples are contaminated and should not be used as
a clean network comparison. In the repeat set, all nine host logs report
zero drops, and every pass reports 512 exact objects, 32 successful RPCs
and zero failed RPCs. The repeat set is the cleanest timing evidence here,
but it remains only three runs per topology with a fixed two-lane client.
Across the nine matched repeated passes per topology, the median of each
12-owner rate divided by four times the matched 3-owner rate was
**27.7%**. That is 1.11× the paired 3-owner throughput and falls below
the [scale target](PRODUCTION.md#evidence-required-before-release).
The original and repeat records use `guest-load-scale-v1`. The full
source and launcher revisions are absent from the saved scale logs.

## Memory and I/O accounting

`guest-usage` reads Linux procfs for the service PID. The
`before_hwm_kib` and `after_hwm_kib` fields preserve the kernel's
reported `VmHWM` at the two endpoints. Linux can report a lower value at
the end of an interval. When that happens, `hwm_growth_kib` is JSON
`null` and the interval has no reliable high-water result. Exclude it
from peak-memory calculations and report peak coverage separately.
Otherwise, the field is the observed increase in `VmHWM`, including
zero when both samples are equal. It measures the change in the reported
lifetime gauge. Group-wide simultaneous peaks require separate sampling.
RSS is an approximate endpoint sample that can fall. The table gives
the largest single-process `after_hwm_kib` observed across the three
historical read runs for each role and topology.

| Run | Groups | Router max `after_hwm_kib` | Owner max `after_hwm_kib` |
| --- | ---: | ---: | ---: |
| Original | 1 | 13,660 KiB | 12,192 KiB |
| Original | 2 | 13,800 KiB | 11,284 KiB |
| Original | 4 | 14,376 KiB | 10,268 KiB |
| Repeat | 1 | 13,584 KiB | 11,952 KiB |
| Repeat | 2 | 12,564 KiB | 11,084 KiB |
| Repeat | 4 | 12,568 KiB | 10,212 KiB |

Process `read_bytes` and `write_bytes` are Linux task accounting. Separately,
the guest runner syncs before sampling `/sys/class/block/vda/stat`; the
reported 512-byte sector and flush deltas cover the whole guest virtual
device and filesystem interval. Neither counter reports physical media
traffic. The original seed and audit totals were:

| Groups | Seed owner process writes | Seed owner guest-block writes | Owner flushes | Audit owner process reads | Audit owner guest-block reads |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 210,186,240 B | 214,093,824 B | 384 | 201,326,592 B | 201,326,592 B |
| 2 | 212,484,096 B | 219,377,664 B | 723 | 201,326,592 B | 201,347,072 B |
| 4 | 216,563,712 B | 228,470,784 B | 1,347 | 201,326,592 B | 201,347,072 B |

The guest-block write totals exceed process write totals by 3,907,584,
6,893,568 and 11,907,072 bytes. These counters have different scopes;
the difference is not attributable to a specific layer. Per-owner seed
amplification uses the full 64 MiB input as denominator, even for a shard
owner. It is not per-shard amplification. The router reported zero writes
in the measured seed intervals.

## Phase cost verifier

Use `guest-cost` for new phase-resolved measurements. Establish phase
boundaries in the runner and coordinate them across guests. For a hit
pass, finish readiness and health checks before capturing the start
snapshots, then capture the end snapshots after the verify workload
completes. Record the trial, topology, pass, and the runner's start and
end markers with the raw block, network and process snapshots and each
guest's boot ID. Include any sync or collection overhead in the recorded
interval and keep that interval separate from the client's elapsed time.
For each device, run `disk-deltas BEFORE AFTER 0` on same-device,
same-boot block-stat snapshots and put its entire JSON result under
`disk`. The zero divisor
leaves logical input accounting to the verifier. Capture process
snapshots with `guest-usage PID` before and after, then run
`guest-usage BEFORE AFTER` to compute the process delta. Reconciliation
rejects a changed PID, process start time or boot ID, decreasing
cumulative CPU or I/O counters, and invalid RSS or HWM samples. A
regressing HWM leaves the validated CPU and I/O deltas usable.

The `forge-guest-cost-input-v1` JSON manifest contains a `baseline`
array of any unmeasured successful seed reports and an ordered `phases`
array. Each phase carries `phase` (a unique name), `kind`, `groups`,
`loads` (full successful seed or verify reports), and `devices`.
Use `seed` for fresh seed ranges with no other workload, `hits` for
verify-only phases with stable placement and no maintenance, and
`mixed` for growth, repair or overlapping work. Supply one device record
per guest, each with `guest`, `role`, `device` and `disk`.
Guest 1 is the router, and guests 2 through `1+3*groups` are owners.
Optional `network` objects carry isolated-link `rx_bytes` and
`tx_bytes` deltas. These are guest endpoint counters. A guest device
label must remain stable across measured phases. To include process
accounting, add the guest's captured `boot_id` alongside that device's
`usage` JSON delta. Process and block counts are reported separately.

To link a cost document to the scale summary, add the complete
`guest-scale-evidence-v1` object under `scaleEvidence` on one `hits`
phase. That phase must contain the exact embedded `verify` as its only
load report and a process delta for every guest. The topology must match
the health record, each process delta must match the associated boot
ID, and the router boot must match the scale evidence. Use one linked
phase per cost manifest. Other phases in the same manifest can account
for seed or mixed work. A block-stat row contains counters only. Scope
identifiers come from the capture runner, so keep the raw source
snapshots and interval metadata with the report.

```sh
guest-cost trial-manifest.json > trial-cost.json
guest-summary reports/pair1-3owners-cost.json reports/pair1-6owners-cost.json \
  reports/pair1-12owners-cost.json
```

The summary rechecks the load range and each guest's usage against the
boot ID retained in the cost output. Regenerate older linked outputs
that omit those IDs. Both readers reject RPC percentiles that require
more time than the declared client lanes could have supplied.
`costLinked: true` records that the scale evidence came from a cost
document and passed these consistency checks. The summary compares
throughput and RPC latency from the embedded client report. Counters
from another pass on the same boot can satisfy the same checks, and
block and network deltas carry no interval identity. Use the cost report
for per-phase accounting only when the runner's retained snapshots and
markers identify the measured interval for that pass.

The verifier rejects overlapping seed ranges and verifies that reads
cover previously acknowledged ranges. In a mixed phase include a
completed seed report before a verify report that depends on it.
Output separates owner and router I/O, verified payload and unique seed
bytes. Mixed phases cannot identify the cause of a device write. Missing
observations stay unknown in aggregate network and flush totals. Pure
hit phases report measured writes with no seed denominator. The older
tables above use whole-interval snapshots and cannot be split after
the fact.

## Scope and next evidence

The 4-, 7- and 13-guest topologies share host CPU, RAM, hypervisor and
physical storage. A userspace bridge is not a physical network. This
experiment does not cover host loss, power loss, device exhaustion,
sustained churn, repair under foreground load, authenticated remote
membership, or independently durable metadata. It does not establish
linear scale-out: the client stays at two lanes and the corpus is only
512 objects. The next scale gate needs separately failed physical hosts,
real device counters, a larger concurrent workload, repeated clean
runs, and explicit crash/recovery checks with exact post-recovery audits.
