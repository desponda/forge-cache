# Guest scale sweep

This experiment ran the same deterministic 512-object corpus through one,
two and four three-owner groups. Each object is 128 KiB: 64 MiB of unique
input and 192 MiB stored across three replicas. The maximum topology was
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
  --example guest-usage --example disk-deltas
```

On Linux, run the example tests with:

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --example guest-load --example guest-summary \
  --example guest-usage --example disk-deltas
```

These fixtures use Linux procfs and the service storage module is gated to
Linux, so this combined command does not run on macOS.

`guest-load scale seed PORT FIRST COUNT CLIENTS` writes the deterministic
corpus. `guest-load scale verify PORT FIRST COUNT CLIENTS` re-reads and
checks it. Both print one JSON `guest-load-scale-v1` report. The in-process
tests cover lane partitioning, exact successful writes and reads, placement
counts, and a corrupted response that must fail without retrying. The
`guest-summary` example accepts ordered triplets of verify-report files:
3-owner, 6-owner, then 12-owner. Each triplet must have identical range,
client count and placement distribution. It validates the reports before
computing per-topology rates, paired speedups, scaling efficiency and
observed RPC p99. Its tests cover mismatched workloads, malformed or
incomplete reports, duplicate JSON fields and oversized inputs.

For example, on the router guest after all owners are ready, run:

```sh
guest-load scale seed 19000 0 512 1 > seed.json
guest-load scale verify 19000 0 512 2 > verify.json
```

Save one verify report per topology and trial. To summarize one paired
triplet from a shell with the example executable on `PATH`, use:

```sh
REPORTS=reports
guest-summary "$REPORTS/trial-3-owners.json" \
  "$REPORTS/trial-6-owners.json" "$REPORTS/trial-12-owners.json"
```

Append another ordered three-file triplet for each additional trial. Do
not pass the seed report: the summarizer accepts only completed verify
reports.

For the VM run, set `LAB_ROOT` to a fresh copy of the host lab bundle and
run its `compare.sh` from that directory. The script uses fixed output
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
following three passes on each guest set. These are not guaranteed empty
cache reads. The tables show the original run, including its bridge
anomalies, and the second run, which completed with zero bridge drops.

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

## Memory and I/O accounting

`guest-usage` reads Linux procfs for the service PID, not for itself.
`after_hwm_kib` is that process's absolute lifetime `VmHWM` after the
measured phase; `hwm_growth_kib` is only the increase over the pre-phase
snapshot. Use the absolute after value when describing the observed
per-process high-water mark. Do not treat HWM growth as peak memory or
sum per-process lifetime peaks as a simultaneous group peak. RSS is an
instantaneous sample and can be below HWM. The table gives the largest
single-process `after_hwm_kib` seen across the three read runs for each
role and topology, not an aggregate memory total.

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
