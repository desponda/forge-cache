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

## Replay a complete measurement

Capture launcher stdout in `host.log` and stderr separately. The host writes
three switch rows after the last clean exit. Use the same format as the
[ten-guest outage verifier](../../../../native/service/examples/quorum-guests/README.md#ten-guest-owner-and-voter-outage)
with phase `fresh`, the UUID of this control boot and slots 1 through 3 in
network order. The reference command is `./scale 3 >host.log 2>launcher.err`.
Keep the ten serial logs and `host.log` together. Place the four sets
directly under `initial0/`, `initial1/`, `present0/` and `present1/` in one
trial directory. From the repository root on Linux run

```sh
CARGO_BUILD_JOBS=1 cargo run --locked --offline --release \
  --manifest-path native/service/Cargo.toml --example quorum-guests -- traffic "$TRAFFIC_ROOT"
```

The [reader](../../../../native/service/examples/quorum-guests/traffic.rs)
prints one `forge-quorum-traffic-guests-v1` document only after verifying
all 44 files, 40 distinct boots, 24 distinct storage pins and three voter
identities per plan. Each guest hashes the same ten files before readiness,
including `boot.sh` staged as `run.sh` and the controller staged as `growth.sh`.
Compare `files` and `workload_sha256` across repeats. Hold the launcher,
kernel, initrd, volume map and resource assignments fixed separately.
These inputs remain the responsibility of the launcher.

Replay requires exact seed and prepare events, a miss from one of the
three targets for moving ID 105 on the initial plan or all 480 direct
checks on the present plan, then the active receipt, newer CONFIG revision
with unchanged pins, 320 routed checks and 480 direct checks. One miss
alone cannot demonstrate empty storage. Retain fresh-volume provenance.
The reader subtracts every raw counter independently and checks that the
result can account for the required uncompressed payload. A slower or more
expensive run still reports its actual traffic.

For the measurement to count, all samples on each side must bracket the
worker in the correct order. The interval from worker launch through
collection must be positive and at most 120 seconds. Allow at most one
second from readiness through launch and one from collection through the
last counter. Require the final control event within the 310-second
launcher budget. `timing_centiseconds` reports both snapshot widths, gaps
between samples and worker, the worker span and the complete outer
interval. These acceptance limits include orchestration overhead.
Earlier runs without the timing, plan and hash rows cannot pass replay.

## Measured transfer cost

Three complete trials used the same ARM64 service and probe on one host
with separate disposable ext4 volumes. Each trial ran all four plans.
The order was initial 0, initial 1, present 1, present 0 in trial 1,
present 0, present 1, initial 1, initial 0 in trial 2 and initial 1,
initial 0, present 0, present 1 in trial 3. Every plan passed offline
replay. Across the 12 plans, 120 distinct guest boots completed and the
postflight audits checked 5,760 assigned copies. The outer counter
intervals extended past the worker spans by at most 20 ms in total.

Each total sums the three control links in both directions, in bytes.
Destination RX is included in the total. The reduction is measured
within the same pair.

| Trial | Targets | Stream total | Local total | Stream destination RX | Local destination RX | Reduction |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Initial | 81,352,670 | 46,694,601 | 34,786,052 | 217,245 | 42.60% |
| 1 | Present | 34,857,391 | 185,827 | 34,632,577 | 58,758 | 99.47% |
| 2 | Initial | 81,344,509 | 46,686,695 | 34,778,227 | 213,727 | 42.61% |
| 2 | Present | 34,850,979 | 186,354 | 34,631,460 | 58,956 | 99.47% |
| 3 | Initial | 81,352,025 | 46,688,762 | 34,785,613 | 212,884 | 42.61% |
| 3 | Present | 34,835,008 | 186,729 | 34,629,435 | 58,959 | 99.46% |

The three missing copies still required source reads and three uploads
on the initial plan. Both plans avoided returning 33,030,144 bytes of
payload to the worker when the destinations verified locally. Protocol
framing also changed. The setup and full direct audit stay outside the
interval. These runs do not establish owner CPU cost, device savings or
build speed.

The historical kernel and initrd match the [parent setup](../README.md#stage-and-boot-each-phase).
The external launcher was updated to label switch receipts. SHA-256
identifies the measured inputs.

| Input | SHA-256 |
| --- | --- |
| Launcher | `f97567154d7f13aaf5343377b90be050a47ab0cc40f033ea5809f31e0e955732` |
| Service | `4d11acea5b33ee9a75660d569109bb19ed8bc42e7572379b3c92a0a488176a05` |
| Growth probe | `5e29abcc8608f88ce2769fa687370093588081ebed2a2f45e3d20cfbaed9ec86` |
| Ten-file workload | `909a97c24b1a843bf341bb7f2a356c8408e7a15384902017a4a5d993f397063f` |

An earlier preloaded run failed before the copy interval because it
attempted to seed existing keys. The current `restage` mode verifies
both routes before re-sending CAS data. Preliminary runs without all
timing and identity records are excluded from the table.
