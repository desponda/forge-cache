# Eight receipt counters under queued writes

In twelve matched pairs, splitting the shared receipt count across
eight counters shortened every measured write wave. The largest change
was with one owner stopped. Opposite-router reads took longer on average
and the busiest counter saw 148 receipts out of 8,192 slots. Keep
[striping](decisions/0036-striped-receipts.md) opt-in. This trial exercised
one lightly populated cluster on one physical machine.

## Same work on both paths

Each run used two routers, six standard owners, three local etcd voters
and two acknowledgements. Every one of the 24 runs confirmed 1,024 writes,
1,024 matching catalog receipts and 1,024 exact reads through the opposite
router, without reconciliation or an admission refusal. In each of the
12 outage runs the same 495 keys needed repair. Reopening the original
store cleared all debt. Direct reads there verified 2,027,520 bytes per
run. Stopped status showed one active generation, 1,024 objects, no
actions and no debt. The striped lane counts were 110, 133, 122, 136,
132, 112, 131 and 148.

The table gives arithmetic means of six runs per cell. RPC p99 is the
mean of six per-run nearest-rank percentiles. Wave times are elapsed
wall times. The read wave used 64 RPCs, each carrying 16 items. The
write wave used 1,024 RPCs, each carrying one item.

| Measure | Healthy, shared | Healthy, striped | Owner down, shared | Owner down, striped |
| --- | ---: | ---: | ---: | ---: |
| Write wave ms | 11687.0 | 11378.5 | 11455.8 | 10395.0 |
| Write RPC p99 ms | 304.79 | 282.99 | 310.94 | 262.39 |
| Read wave ms | 11.95 | 13.04 | 12.89 | 13.69 |
| Read RPC p99 ms | 4.83 | 5.61 | 5.14 | 5.63 |
| Device writes | 24928.8 | 24252.7 | 28049.7 | 26775.2 |
| Device MiB written | 135.07 | 132.91 | 155.32 | 149.04 |
| Device busy ms | 13098.5 | 12628.3 | 19109.8 | 17832.0 |
| Device flushes | 3360.7 | 3260.3 | 5072.3 | 4750.2 |
| Rejoin to zero debt, s | – | – | 14.750 | 14.314 |

Across the six owner outages per configuration, the mean write wave
was 9.3% shorter with eight counters and the mean write p99 fell 15.6%.
With all owners present these changes were 2.6% and 7.2%. Device busy
time fell 6.7% in the outage runs and 3.6% in the healthy runs. Mean
read waves were 0.80 ms and 1.09 ms longer respectively. These short
checks after writes are sensitive to timing noise. Recovery was faster
in just three of six pairs. Do not extrapolate a recovery improvement.

Device deltas include initialization, owner and voter traffic, reads,
repair, final checks, shutdown and filesystem drain. A single shared
device cannot separate those costs. Fewer write requests do not show
which process caused the difference. Both arms aim for **three copies**
and performed the same logical work.

## Reproduction and limits

Use source `b1468a270754f13e244159f42fb3efccf2007d1c` and the
[pressure build instructions](../native/service/examples/quorum-pressure/README.md).
The recorded runs used the same ARM64 Linux release binaries, four
virtual CPUs, 2,979,816 KiB of guest memory, router RAM caching
disabled and a fresh 768 MiB ext4 device mounted with `noatime` in
each guest. Reserve more free space for general pressure testing.
Use one fresh guest per row of the [run data](STRIPED_PRESSURE.csv)
in file order. Within each owner condition, each configuration
ran first in three of the six pairs. Keep each pair adjacent and run
serially.

With the five executables staged under `/host`, write reports off the
measured device. Set `arm` to `healthy` or `owner-down`, and
`counters` to `1` or `8`. In a disposable Linux guest where the fresh
volume is mounted on `/data` as `vda`, use

```sh
set -eu
umask 077
mkdir /data/private
export TMPDIR=/data
set --
case "$counters" in
    1) ;;
    8) set -- --striped ;;
    *) exit 2 ;;
esac
sync
cat /sys/class/block/vda/stat > /tmp/pre.stat
rc=0
/host/quorum-pressure "$@" /host/etcd /host/etcdctl /host/forge-service \
  /host/quorum-load /data/private/lab "$arm" singletons 16 100000 1024 \
  > /tmp/pressure.json || rc=$?
sync
cat /sys/class/block/vda/stat > /tmp/post.stat
exit "$rc"
```

Keep both samples, JSON, logs and exit status even on failure. Subtract
one-based fields 5, 7, 10 and 16 for completed writes, 512-byte sectors
written, busy milliseconds and flushes. Require the outer verdict,
the exact IDs on each opposite router, and the recovery checks described
in the launcher guide. The nested load exits 1 in a successful outage
run because it observes the expected debt before rejoin.

## Earlier failures and remaining work

The [first isolated comparison](VERIFICATION.md#striped-catalog-accounting)
exhausted owner admission in all four runs. A subsequent development
comparison completed 23 of 24 runs. One healthy shared-counter run
returned `ABORTED` on ID 100462 after about 402 ms. Its other 1,023
writes were committed and verified. The available evidence does not
establish the cause. Those trials used earlier code and are excluded
from the table. The final series retained all 24 attempts.

Repeat with independent data and metadata disks, near-capacity counters,
skewed keys, concurrent reads, a slow voter and a wider range of client
counts. Reduce read and recovery variance before deciding on defaults.
