# Quorum growth transfer trial

Run four independent fresh boots on the [ten-guest topology](../README.md#ten-guest-topology).
Each boot uses empty ext4 volumes for six owners, three voters and one
control guest on a single physical host. Only the control guest joins
all three isolated networks. Compare streamed and owner-local verification
within each starting cohort.

| `traffic-plan` | Target copies when measurement starts | Worker verification |
| --- | --- | --- |
| `initial 0` | Empty stores. The preflight requires a direct miss for moving ID 105. | Stream payloads to the worker. |
| `initial 1` | Same empty-store preflight. | Verify on each destination owner and return a compact receipt. |
| `present 0` | Caller restage and direct audit have verified every target copy. | Stream payloads to the worker. |
| `present 1` | Same caller restage and direct audit. | Verify on each destination owner and return a compact receipt. |

## Stage one plan per fresh boot

Use the [parent staging instructions](../README.md#stage-and-boot-each-phase),
including the matched `guest-lab` service and probe, etcd/etcdctl, guest
kernel and initrd. Stage [boot.sh](boot.sh) as `bin/run.sh` and the
[control runner](../run.sh) as `bin/growth.sh`. Add
[traffic-trial.sh](../traffic-trial.sh) and [traffic.sh](traffic.sh) under
their own names in `bin/`. The guests see that directory as read-only
`/host`. Use a new phase directory and ten fresh images for each plan.
Keep the build, binary hashes, CPU architecture, vCPU allocation, memory,
disk sizes and network configuration matched across all four launches.
The launcher sets guest CPU and memory. The service uses two Tokio worker
threads, and the probe uses a current-thread runtime.

From the fresh phase directory, set `PLAN` to one table entry and stage
the phase and snapshot marker files before boot.

```sh
(
  set -eu
  umask 077
  case "$PLAN" in 'initial 0'|'initial 1'|'present 0'|'present 1') ;; *) exit 1 ;; esac
  for marker in settings traffic-plan traffic-before traffic-after go stop outage-mode; do
    test ! -e "bin/$marker"
    test ! -L "bin/$marker"
  done
  printf 'fresh\n' > bin/settings
  printf '%s\n' "$PLAN" > bin/traffic-plan
  : > bin/traffic-before
  : > bin/traffic-after
  chmod 0444 bin/settings bin/traffic-plan bin/traffic-before bin/traffic-after
  ./scale 3
)
```

The plan must be one newline-terminated line in a regular file. The two
regular traffic markers authorize snapshots. The control guest takes them
at the prescribed points without waiting for the launcher. Keep
`outage-mode` absent. Follow the parent's `go` and `stop` handshake.
Allow no other clients before `CONTROL_COMPLETE phase=fresh`. Require
the traffic completion marker, all role completion receipts and ten
`FORGE_VM_EXIT=0` lines. The transfer trial ends at the first boot.

Owners keep the same 64 MiB byte quota, 1,024 object slots and 4,096
parts in every arm. The role script enables `FORGE_LOCAL_VERIFY=1` on
owner slots 4–6 for all four launches. Only the measured worker's flag
varies within a pair. Routers keep the default strict three-ack policy.
The reference launcher allows 310 seconds. Role scripts have a
330-second budget. The measured worker, restage and complete audit
commands each have a 120-second controller limit. The initial miss
probe has a six-second controller limit.

## Seed, prepare and measure

The control runner initializes strict generation 1 and saves its bootstrap
to `/data/catalog.conf`. It seeds IDs 0–159 with 128 KiB CAS objects and
their action results, verifies both routers, prepares the weight-one
append, and checks the pending CONFIG revision and owner pins. It then
replaces router A on port 19000 and keeps router B on port 19001.

The following guest commands describe the inputs used by the runner.
Run `seed` only on the fresh generation-1 range. It requires both routes
to report misses and publishes both CAS and action results. Only the
`present` plans use `restage` after prepare. It first verifies the entire
existing cohort on both routes, then resends the immutable CAS payloads
through the prepared placement and verifies both routes again. It makes
no ActionCache updates. The direct audit checks 480 exact copies on the
assigned groups, including 252 target copies of the 84 moving objects,
against the prepared owner pins.

```sh
# Fresh generation 1
/host/quorum-growth-probe seed 19000 19001 0 160
# Present plans only, after prepare
/host/quorum-growth-probe restage 19000 19001 0 160
/host/quorum-growth-probe guest-direct 1 0 160
```

The runner snapshots all three control NICs immediately before launching
the worker and immediately after it succeeds. The worker accepts
`FORGE_LOCAL_VERIFY=0` or `1` from the second field of the plan.

```sh
FORGE_LOCAL_VERIFY="$VERIFY" FORGE_PREFILL_MIB_PER_SECOND=4 \
  /host/forge-service guest-quorum-grow /data/catalog.conf 1 1 19104,19105,19106
```

The 4 MiB/s pace charges logical input, with up to one object of burst
and no accumulated idle credit. It applies whether the targets already
have the bytes or need copies. The required worker receipt is
`state=active generation=2 covered=160 scanned=160 moving=84 logical_bytes=11010048`.
The controller checks that the committed CONFIG has a newer revision
and the prepared pins, then verifies both routers and repeats the
480-copy direct audit outside the measurement window.

## Account and retain evidence

For the 84 moving objects, let `B = 11010048` bytes. These are expected
object payloads for healthy peers with no retries during the worker
interval. Directions are from the control guest's perspective.

| Cohort | Source network 0 RX | Target network 1 TX | Target network 1 RX, mode 0 | Target network 1 RX, mode 1 |
| --- | ---: | ---: | ---: | --- |
| Initial | `B` read from a current owner | `3 × B` uploaded | `3 × B` read back after upload | Compact verification replies |
| Present | No source payload | No uploads | `3 × B` streamed to verify existing copies | Compact verification replies |

The total streamed verification payload is 33,030,144 bytes in either
mode-0 arm. Misses, acknowledgements, headers and retries add traffic.
Network 2 carries catalog and voter traffic. The script subtracts
matching control NIC counters once per link and requires matching guest
boot, interface, MAC and ifindex with monotonic counters. The sequential
samples include all traffic seen by those NICs. They measure neither RPC
counts nor owner CPU or device I/O. Record CPU separately if comparing
the cost of hashing on owners against hashing on the control guest.

Keep the launcher and ten serial logs, input hashes and plan, slot map and
volumes for successful and failed runs. Preserve `/data/catalog.conf` and
the control guest's `/data/evidence`, including the timeline,
`route-pending.*`, `traffic-pending.*`, `route-committed.*`, `grow.out`,
`grow.err`, `traffic-before.nic`, `traffic-after.nic`, `traffic-deltas`,
the empty or prestaged preflight, and both postflight receipts
(`traffic-postflight.jsonl` and `traffic-direct.jsonl`). The serial
capture also carries the before/after samples and final direct receipt.
The trial covers one host, one bounded corpus and an idle worker window.
