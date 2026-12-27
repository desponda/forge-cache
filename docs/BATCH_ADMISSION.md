# Batch writes on a shared disk

Small client requests can be expensive even when their payload fits in
one page. In these short runs, all eight trials with bounded writer
admission completed. The healthy runs with 16 items per RPC also
needed about one sixth as many guest write completions as the same
objects sent one at a time.

## Workload

Use the [pressure launcher](../native/service/examples/quorum-pressure/README.md)
with pinned etcd and etcdctl 3.7.5, the locked release Linux ARM64 musl
service, and its matching Rust load tools. Run each arm twice in a
fresh isolated guest. The measured guests had Linux 7.3.9, four vCPUs,
3 GiB of RAM and a fresh 768 MiB virtual ext4 data disk mounted with
`noatime`. Allow more scratch when retaining results or scaling the
corpus. Use default block accounting and keep the driver, all three
voters, six 32 MiB owners, two routers and their evidence on the same
guest. The services used loopback, two required copies during loss
and a three-copy repair target. Router RAM was off.

Set `TMPDIR` and the fresh private parent of `NEW_ROOT` on the test
disk. The following example uses a new directory for one run. Save
the results off the measured filesystem. Require the launcher's own
successful exit and inspect its JSON even after failure.

```sh
export TMPDIR=/data
mkdir -m 700 /data/private
sync
cat /sys/class/block/vda/stat
/host/quorum-pressure /host/etcd /host/etcdctl /host/forge-service \
  /host/quorum-load /data/private/lab owner-down receipts 16 100000 1024
sync
cat /sys/class/block/vda/stat
```

Replace `owner-down` with `healthy` for the intact cluster and
`receipts` with `singletons` for one-item calls. Sixteen clients
submit 1,024 distinct 4 KiB objects. Each uses one router for writes
and the opposite router for readback. There are 64 or 1,024 timed
write calls and 64 cross-read calls. The outage stops the first owner
before traffic. A successful degraded load leaves 495 repair tickets.
The outer launcher reopens the original owner, waits for zero tickets
and checks all 495 restored objects directly before the final census.

## Short trials

The service change was measured at `5d837be0` against `2ca8a071`, using
the latter commit's load tools for both. The newer paired tools also
record ordered call outcomes. These rows use the original all-call
samples. Every row acknowledged, published and verified exactly
1,024 items without a reconciliation RPC. Each cell holds two runs
in the same order. All times are milliseconds except recovery.

| Write mode | Owner state | Write wave | Write p99 | Cross-read p99 | Repair to zero (s) |
|---|---|---:|---:|---:|---:|
| Up to 16 | Healthy | 2,354 / 2,309 | 702 / 742 | 9.03 / 8.14 | — |
| Up to 16 | Down | 2,656 / 2,830 | 887 / 956 | 4.62 / 7.22 | 16.47 / 15.51 |
| One | Healthy | 18,329 / 18,515 | 390 / 396 | 5.54 / 6.75 | — |
| One | Down | 19,152 / 17,734 | 471 / 416 | 4.86 / 5.05 | 15.44 / 14.35 |

Pool call samples across lanes and take the nearest rank. With 64
calls p99 is the largest sample. The outage driver's inner zero-debt
verdict fails until repair runs. Count a recovery only after the
outer driver has checked the restored owner and stopped census.

| Write mode | Owner state | Guest writes | Bytes written | Flushes | Weighted I/O ms |
|---|---|---:|---:|---:|---:|
| Up to 16 | Healthy | 5,703 / 5,763 | 51,503,104 / 51,437,568 | 838 / 834 | 10,594 / 10,081 |
| Up to 16 | Down | 11,148 / 11,329 | 83,488,768 / 83,902,464 | 2,734 / 2,749 | 25,145 / 25,523 |
| One | Healthy | 37,782 / 37,826 | 197,750,784 / 198,295,552 | 5,083 / 5,083 | 86,850 / 88,707 |
| One | Down | 39,755 / 39,490 | 216,473,600 / 214,192,128 | 7,155 / 7,061 | 98,026 / 93,289 |

Subtract the first block sample from the second. Use one-based
fields 5, 7, 16 and 11 respectively. Multiply sectors by 512 for
bytes. Weighted time sums time across outstanding I/O. The interval
includes setup, client work, voters, owners, verification, repair when
needed, shutdown and final sync. It cannot attribute cost to a specific
process, physical device or cloud bill.

## Grouping queued singleton writes

With three writers active, the router can combine adjacent one-item calls
that are waiting for the same triple. Test the logical writer limit alone
at `37b6ea6e` against grouping at `bd3b231b`. Both start from `0548e6b2`.
Use the `37b6ea6e` load tools for both services. These are development
checkpoints before the later per-item expiry fix and the mixed-upload
integration. Repeat the `singletons` procedure above. Run the control
first in pair 1 and the grouped service first in pair 2 for each owner
state. The eight trials used fresh disks. The acknowledgement policy,
placement, data and device sampling boundaries were unchanged.

Every trial produced 1,024 successful write calls and 1,024 verified
items from the other router. Every degraded trial created 495 tickets
and ended with those 495 items directly verified on the restarted owner
and no outstanding tickets. The write phase excludes recovery. The
whole-device samples include setup, reads, any repair and final audit.

| State and policy | Write ms | Write p99 ms | Cross-read p99 ms | Recovery s |
| --- | ---: | ---: | ---: | ---: |
| Healthy, separate | 18,498 / 17,741 | 382.95 / 363.77 | 6.18 / 4.97 | — |
| Healthy, grouped | 12,779 / 12,740 | 328.79 / 328.76 | 4.27 / 5.30 | — |
| Down, separate | 18,038 / 19,340 | 403.09 / 461.58 | 6.58 / 6.05 | 14.36 / 15.44 |
| Down, grouped | 12,001 / 13,408 | 332.88 / 368.96 | 4.97 / 6.93 | 16.49 / 16.51 |

| State and policy | Writes | Bytes written | Flushes | Busy ms | Weighted ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Healthy, separate | 37,674 / 37,486 | 198,664,192 / 196,804,608 | 5,150 / 5,053 | 19,671 / 18,802 | 88,613 / 84,715 |
| Healthy, grouped | 26,308 / 25,901 | 148,856,832 / 145,494,016 | 3,693 / 3,653 | 13,445 / 13,361 | 60,780 / 60,093 |
| Down, separate | 39,222 / 39,648 | 212,611,072 / 214,286,336 | 6,818 / 7,151 | 25,574 / 27,307 | 95,122 / 98,348 |
| Down, grouped | 30,024 / 30,267 | 172,982,272 / 171,745,280 | 5,704 / 5,686 | 19,519 / 21,009 | 66,557 / 73,656 |

Across the two orders the guest completed 30.5% fewer writes when
healthy and 23.6% fewer during loss and recovery. Average repair time
**increased** from 14.90 s to 16.50 s. Cross-read p99 also rose in the
second pair. Report both when comparing the shorter write phases. A
guest block operation may include merged I/O. These counters cannot
identify individual voter or owner costs, billable IOPS or device wear.
An actual batch of 16 remains substantially cheaper in this workload.

## Earlier limits

These trials varied only the admission strategy under the same
offered load. The results are acknowledged items out of 1,024.
A dash marks a combination that was not run.

| Active writers and shared wait | Batch healthy | Batch down | One healthy | One down |
|---|---:|---:|---:|---:|
| Body slots only, 25 ms | 208 / 224 | 224 / 256 | 22 / 22 | 29 / 31 |
| Body slots only, 250 ms | — | — | 1,024 / 1,022 | — |
| Body slots only, 100 ms cumulative waiting | — | — | 962 / 954 | — |
| Body slots only, 500 ms | 208 / 304 | 649 / 720 | 1,024 / 1,024 | 1,023 / 1,020 |
| Four, 500 ms | 1,024 / 1,024 | 944 / 944 | 1,024 / 1,024 | 1,024 / 1,024 |
| Four, 1 s | 1,024 / 1,024 | 1,016 / 1,024 | 1,024 / 1,024 | 1,024 / 1,024 |
| Three, 1 s | 1,024 / 1,024 | 1,024 / 1,024 | 1,024 / 1,024 | 1,024 / 1,024 |

With four writers and a one-second cutoff, one outage sample had 64
successful RPC status codes and eight refused items. Inspect per-item
results even on a successful transport. The three-writer setting also
slowed healthy singleton load wall time to 18.62–18.81 s from
16.20–16.63 s with four. Refusing quickly can lower latency for
all calls. Compare accepted work and latency for successful calls
separately.

Two observations on a local guest are insufficient to establish a
throughput target or a durable latency bound. Repeat on separate
hosts and devices. Measure cancellation, slower storage and competing
reads before generalizing the [admission decision](decisions/0038-router-write-admission.md).
