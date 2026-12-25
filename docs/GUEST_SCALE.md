# Guest scale sweep v1

This local sweep compares one, two and four three-owner groups with a fixed 512-object corpus. Each object is 128 KiB, so the input is 67,108,864 bytes (64 MiB); a full three-copy set contains 201,326,592 payload bytes (192 MiB). The run checks placement, exact content, process I/O and guest virtual block counters. It is a guest-topology experiment on one physical host, not multi-host scale or durability evidence.

## Protocol and provenance

The saved experiment is under `/tmp/forge-lab13`. `compare.sh` runs one seed and one direct-owner audit for each group count (1, 2, 4), then three fresh read runs for each group count. Read order rotates as 1/2/4, 2/4/1, and 4/1/2. Each read run makes four complete passes over the same seeded image: the first pass follows fresh guest and service startup; the next three reuse the same guests and stores. The scale client uses two lanes, 16 objects per RPC, 32 RPCs per pass. All read runs enable parallel replica calls.

The source snapshot used for the guest helper is `/tmp/forge-guest-scale` at `0e6ed34819be31219ff5a62de9f35db372d158bc`. The host harness, guest kernel, initrd, images and built executables are local artifacts in `/tmp/forge-lab13`; they are not all tracked in this repository. The saved `compare.log` truncates workload JSON lines at 145 characters. Use the full `node*.log` files for field-level review. A replay needs a fresh copy of the lab bundle because `run.sh` creates fixed output directory names.

The corresponding guest helper build command is:

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example guest-load --example guest-usage --example disk-deltas
```

The test harness is macOS Virtualization.framework. Its router VM has 3 vCPUs and 1.5 GiB RAM; each owner VM has 1 vCPU and at least 640 MiB. Every guest has an ext4 filesystem with `noatime` on its own 1 GiB virtual disk image. The host attaches images with uncached I/O and full synchronization. A host userspace bridge connects isolated socket pairs for each owner triple.

## Seed and reopened-owner audit

Each seed run uses one client lane and sends 32 successful 16-item writes. The seed rate is 64 MiB divided by the reported elapsed time. The following audit opens the saved owner stores directly, sends the same 512 expected digests to each owner, and checks exact bytes for that owner’s computed group plus empty `NOT_FOUND` results for other groups.

| Groups | Guests (router + owners) | Seed elapsed | Seed rate | Direct owner audit elapsed, median / max |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 4 | 3.013 s | 22.27 MB/s | 450.2 / 452.8 ms (3 owners) |
| 2 | 7 | 4.313 s | 15.56 MB/s | 353.2 / 368.3 ms (6 owners) |
| 4 | 13 | 6.730 s | 9.97 MB/s | 279.8 / 294.7 ms (12 owners) |

The deterministic placement counts were 512 for one group, 237/275 for two groups, and 110/139/127/136 for four groups. Each count is present on all three owners in its group. Across each topology the direct audits verified all 1,536 stored copies, or 201,326,592 exact payload bytes. There were no failed RPCs or guest exits in the saved seed or audit runs.

## First and repeated reads

There are three first-pass observations and nine repeated-pass observations per topology. Rates below use each pass’s 64 MiB verified total. “First pass” means the first full read after the fresh VM and service startup; “repeated” means the next three passes on the same guests. Treat these as first-pass and warm-pass observations: the run does not prove that every guest or host cache began empty.

| Groups | First-pass rate median (range) | Repeated rate median / max | First-pass p99 median / max | Repeated p99 median / max |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 168.15 MB/s (163.37–182.52) | 191.92 / 225.42 MB/s | 32.00 / 36.24 ms | 25.12 / 62.39 ms |
| 2 | 134.14 MB/s (110.62–178.30) | 146.03 / 202.39 MB/s | 31.98 / 47.75 ms | 32.16 / 66.27 ms |
| 4 | 114.37 MB/s (106.28–188.33) | 120.44 / 234.09 MB/s | 44.83 / 50.62 ms | 37.83 / 65.11 ms |

Each p99 is calculated from 32 RPC samples in that pass. Every pass reported all 512 objects and 32 successful RPCs. The read test has two client lanes regardless of topology, so it does not establish saturation or linear scale-out efficiency.

The host bridge logged nonzero `dropped` counts in five read runs:

| Read triplet | 1 group | 2 groups | 4 groups |
| --- | ---: | ---: | ---: |
| t1 | 852 | 870 | 178 |
| t2 | 0 | 744 | 165 |
| t3 | 0 | 0 | 0 |

The 2,809 total includes frames shorter than 14 bytes and failed nonblocking sends; the saved counters do not separate those causes. All corresponding guest workloads still completed without RPC failures and verified exact bytes. These host-bridge events can affect the timing results, especially the first two triplets, so the throughput ranges are not a clean network comparison.

## Process I/O and guest block counters

`guest-usage` snapshots the server process after readiness and around the measured phase. Its `read_bytes` and `write_bytes` are Linux task I/O accounting. Separately, the runner calls `sync` before each `/sys/class/block/vda/stat` snapshot. `disk-deltas` converts sector deltas at 512 bytes and reports flush deltas. Those virtual-device counters include all guest and filesystem activity during the interval; they are not physical host-device writes.

The owner totals for the seed phase and direct audit were:

| Groups | Seed owner process writes | Seed owner guest block writes | Seed owner flushes | Audit owner process reads | Audit owner guest block reads |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 210,186,240 B | 214,093,824 B | 384 | 201,326,592 B | 201,326,592 B |
| 2 | 212,484,096 B | 219,377,664 B | 723 | 201,326,592 B | 201,347,072 B |
| 4 | 216,563,712 B | 228,470,784 B | 1,347 | 201,326,592 B | 201,347,072 B |

The router process reported zero process write bytes in these seed intervals, and its guest block counter also reported zero writes and one flush. The owner block totals exceed owner process write totals by 3,907,584, 6,893,568 and 11,907,072 bytes respectively. The counters cover different scopes, so this difference includes guest filesystem and other process activity; it is not an attribution to a specific storage layer. The audit block-read totals are equal to process payload reads for one group and 20,480 bytes higher for two and four groups.

The per-device seed `write_amplification` denominator is the full 64 MiB input on every guest. For a shard owner this is not that owner’s assigned logical payload. Do not read an individual owner’s ratio as a per-shard amplification factor. The aggregate owner totals above are useful guest-counter observations only; they cannot establish media writes or NVMe amplification.

## Limits and next evidence

This run shows exact reads from the saved owner stores and records guest-level I/O under a fixed workload. The 4, 7 and 13 VMs share one physical host, host memory, hypervisor and physical storage. The network is a userspace bridge, not a physical network. The run does not test host loss, power loss, physical-device exhaustion, sustained churn, repair under concurrent foreground load, or authenticated remote membership. It uses three measured seed runs (one per topology) and three read runs per topology; this is not enough to set production latency or recovery budgets. The first production scale result still needs independent hosts and failure domains, real device counters, more repeat runs with zero bridge drops, larger concurrent load, and explicit crash and recovery checks.

