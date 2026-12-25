# Six-batch guest outage and recovery

The baseline is Forge service commit
`3158066758b37278ef00e20bbab33ec3eeed02d0`. The lab used four ARM64
Linux guests on one physical host, with two vCPUs, 2 GiB of RAM, and a
separate uncached 1 GiB virtual disk configured for full synchronization
per guest. The kernel was Alpine Linux 7.3.9. Each guest mounted its ext4
volume at `/data` with `noatime`. The router and three owners communicated
over separate point-to-point virtual links. Use the addresses in the
[guest disk setup](GUEST_DISKS.md). Client requests run on the router's
loopback interface.

## Reproduce

Use a separate set of private lab volumes. Build the debug guest
binaries for the guest architecture and expose them to the guests through
a read-only share. This fixture uses the existing guest commands and
the default store limits of 1 GiB, 65,536 objects, and 262,144 parts.
The recorded repair queue capacity was 65,536 entries.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example guest-load --example disk-deltas
```

1. **Prepare 192 blobs.** Start each owner with
   `forge-service guest-owner /data/run2 PORT` on its assigned port
   (19101 through 19103). Start `forge-service guest-router /data/run2`
   on the router guest with the default three acknowledgements. Require
   full `guest-health /data/run2` at generation 1. Run the commands below
   from the router. The recorded seed used IDs 0–63 in the fresh-store
   phase and 64–191 in a second boot with the same volumes. In the fresh
   phase the router delayed launch by two seconds and waited one second
   before its health check. The owners allowed 12 seconds after launch.
   In the second boot the live intervals began after startup, health
   and the first synchronized samples. The router waited one more
   second before writing and the owners waited 15 seconds before their
   final synchronized samples. Stop serving
   processes with SIGTERM, wait for exit, and retain the role-labelled
   images together at each phase boundary.

   ```sh
   guest-load seed 19000 0 64
   guest-load verify 19000 0 64
   # On the next boot with the same four volumes and all owners healthy
   guest-load seed 19000 64 128
   guest-load verify 19000 64 128
   ```

2. **Run six degraded writes.** Boot the router and owners 1 and 2 with
   their original volumes. Leave owner 3's guest absent for the entire
   phase. The two owners started immediately and stayed up for 30 seconds
   before SIGTERM. The router guest waited two seconds, then launched
   `FORGE_MIRROR_ACKS=2 forge-service guest-router /data/run2` and waited
   one second before submitting the following commands. Each seed call
   sends one batch of 16 distinct 128 KiB blobs.

   ```sh
   for first in 192 208 224 240 256 272; do
       guest-load seed 19000 "$first" 16
   done
   forge-service repair-status /data/run2
   guest-load verify 19000 192 96
   ```

   Require all six batches to acknowledge and the status to report 96
   entries and 12,582,912 logical bytes at generation 1. Require exact
   bytes for all 96 through the router, then stop it and preserve the
   volumes. The two owner windows must cover the six writes and the
   verification. Treat a failed request or an early stop as a failed run.

3. **Recover across reboot.** Boot all four guests on their original
   volumes. Owners 1 and 2 started immediately and owner 3 waited five
   seconds before starting. Each served for 33 seconds after its launch.
   The router guest waited two seconds, launched
   `forge-service guest-router /data/run2` with the default three
   acknowledgements, then waited one second before the first
   `repair-status /data/run2`. Require the original 96 entries and
   logical bytes. The router waited a further 18 seconds before checking
   `guest-health /data/run2` and `repair-status /data/run2`. Require
   three responding members and zero debt at generation 1, then run
   `guest-load verify 19000 0 288`. Submit no client writes or manual
   repairs during recovery. Stop and wait for all services.

4. **Audit each reopened owner.** Boot with the same images. Keep the
   router service stopped. On each owner start
   `forge-service /data/run2 19110` on loopback, wait one second as in the
   recorded run, and run `guest-load verify 19110 0 288` locally before
   stopping the service. Require 288 exact payloads per owner. The final
   console logs record this 288-object audit. An earlier 192-object audit
   covers only the seed range.

Wait for readiness before issuing RPCs and retain logs and exit status.
The sleeps above are the recorded schedules on each guest. They do not
synchronize guest clocks or determine the interval from owner readiness
to the last repair. The launcher watchdog was 150 seconds. The client
uses a five-second connect deadline, a 30-second per-RPC deadline and a
30-minute workload deadline. Give each replay an outer timeout and stop
only its supervised processes.

## Baseline observations

| First object ID | Seed command elapsed (ms) | Single update RPC (ms) |
| ---: | ---: | ---: |
| 192 | 2,399.979 | 2,317.460 |
| 208 | 1,076.188 | 991.508 |
| 224 | 3,064.714 | 2,989.534 |
| 240 | 3,069.987 | 3,009.290 |
| 256 | 3,060.000 | 2,972.914 |
| 272 | 3,070.060 | 2,983.765 |

The router verified the 96 new blobs in six read RPCs in 3,231.273 ms.
The first sample after reboot still showed all 96 obligations. The router
logged 96 verified repair completions before the second sample showed
full health and zero debt. The routed check verified 288 blobs
(37,748,736 bytes) in 18 RPCs in 3,587.067 ms. The three independent
loopback audits each verified the same 37,748,736 bytes. Their elapsed
times were 2,945.610, 2,958.034 and 2,952.297 ms in owner order, for 864
verified copies in total.

## Virtual block traffic

Record the kernel block `stat` for each guest's dedicated virtual disk
after mounting and syncing, then again after service shutdown and a
final sync, before unmounting. Save the snapshots outside the measured
volume. Each pair must be from the same disk and boot. The recorded
snapshots used `/sys/class/block/vda/stat`. Pass 12,582,912 logical bytes
to `disk-deltas` for the degraded interval once per observed device, or
zero for recovery and audit.

```sh
sync
cat "$stat" > "$before"
# Run this guest's part of the phase and wait for its service to exit.
sync
cat "$stat" > "$after"
disk-deltas "$before" "$after" "$logical_bytes"
```

| Interval | Role | Guest read bytes | Guest write bytes | Flushes |
| --- | --- | ---: | ---: | ---: |
| Degraded | Router | 1,671,168 | 1,916,928 | 25 |
| Degraded | Owner 1 | 1,855,488 | 15,020,032 | 32 |
| Degraded | Owner 2 | 1,863,680 | 15,044,608 | 32 |
| Degraded | Observed total | 5,390,336 | 31,981,568 | 89 |
| Recovery | Router | 1,687,552 | 1,888,256 | 24 |
| Recovery | Owner 1 | 32,313,344 | 598,016 | 10 |
| Recovery | Owner 2 | 32,321,536 | 598,016 | 10 |
| Recovery | Owner 3 | 19,689,472 | 20,058,112 | 306 |
| Recovery | Total | 86,011,904 | 23,142,400 | 350 |
| Final audit | Router guest | 0 | 0 | 1 |
| Final audit | Owner 1 | 38,592,512 | 581,632 | 8 |
| Final audit | Owner 2 | 38,625,280 | 581,632 | 8 |
| Final audit | Owner 3 | 38,588,416 | 581,632 | 8 |
| Final audit | Total | 115,806,208 | 1,744,896 | 25 |

The degraded interval wrote 2.542 guest block bytes per acknowledged
logical input byte across the router and both present owners. Owner 3
had no degraded snapshot. Recovery cleared 12,582,912 logical bytes of
obligations for owner 3, with no new client input. Recovery and audit have a zero external
write denominator, so their amplification is undefined. The intervals
include filesystem, metadata, startup, shutdown and verification activity.
They cannot attribute every guest write to repair or establish writes
at the host's physical device.

This is a controlled single-physical-host baseline. The evidence covers
acknowledgement under one guest outage, repair debt across reboot, and
exact payload availability on the three reopened volumes. It leaves
independent host loss, power-loss durability, sustained foreground
latency, and physical storage costs to the [production gates](PRODUCTION.md).

## Paired slow connection replay

A failed connection to the missing guest took seconds but returned
`Unavailable`. The router retried that member on every write because only
`DeadlineExceeded` triggered the ten-second cooldown. The
[restart policy](decisions/0009-rolling-restarts.md) now treats a transient
mirror failure taking at least one second as a reason to use the same
cooldown in two-ack mode. Fast refusals still allow an immediate retry on
the next write. The first slow call still pays the connection cost.

For each of six pairs, start two independent copy-on-write clones of the
same four stopped, audited 288-object disks above. Build the same debug
musl configuration for `3158066` and `f6c963e`. Leave the third owner guest
off throughout each run. Repeat step 2 with first IDs 288, 304, 320, 336,
352 and 368 and verify `288 96`. Use `FORGE_CLUSTER_PARALLEL=0` on the
router for pairs 1–3 and `1` for pairs 4–6. Run the baseline first in odd
pairs. This option affects admission and eligible mirror calls. Batch
updates still contact each destination serially.

Each row covers three boots. Times are milliseconds. Report the median
first RPC, median and maximum over the 15 subsequent RPCs, median sum of
the six RPC times per boot and median elapsed time for the 96-object
verification. The final column is the median sum of block writes on the
three active guest disks over the whole phase, in bytes.

| Parallel | Service | First | Later | Later max | Six RPCs | Verify | Guest writes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Off | Baseline | 2,343.51 | 2,969.74 | 3,024.58 | 15,295.51 | 3,253.47 | 32,178,176 |
| Off | Candidate | 2,343.92 | 320.86 | 607.33 | 3,908.61 | 1,283.66 | 32,165,888 |
| On | Baseline | 2,326.98 | 2,971.28 | 3,022.60 | 15,234.54 | 3,242.13 | 32,178,176 |
| On | Candidate | 2,343.85 | 319.84 | 335.43 | 3,939.53 | 1,254.18 | 32,165,888 |

All twelve runs acknowledged the six batches, reported exactly 96 pending
copies covering 12,582,912 bytes and returned all 96 payloads. On a clone
of the first candidate run, repeat steps 3 and 4 with `0 384`. The first
reopened status retained 96 entries. The router completed 96 verified
repairs and reported zero remaining. All 384 blobs matched through the
router and again on each of three independently reopened owners.

The first call was slightly slower in both candidate cohorts. Every later
candidate call in these short runs took less than one second. The host
also ran occasional development work. These samples measure repeated
connection failures within one cooldown on one host, with the scheduler
from the named revisions. They do not bound latency over repeated
cooldowns, simultaneous failures, long outages or independent machines.
Measure unnecessary repairs when the missing owner returns early.
