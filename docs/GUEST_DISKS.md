# Guest recovery on separate ext4 volumes

This Linux lab uses four guests on one physical host. Each guest has a
separate, already mounted ext4 volume at `/data`. Start with private,
empty `/data/actions` on the router guest and `/data/store` on each owner.
Keep each volume and its assigned link with the same guest across
restarts. Use only these preconfigured, isolated links.

To test the loss of an entire router guest during a read, use the
[dual-router rehearsal](../test/guest/quorum-growth/vm/dual/README.md).
It needs a separate set of twelve disposable disks. It uses a test
relay at the client address. The client must reconnect and retry. The
relay and control guest stay up for the duration of each phase.

For the larger one-, two- and four-group throughput sweep and its
limitations, see [guest scale evidence](GUEST_SCALE.md). That sweep also
documents the `guest-load scale`, `guest-load headroom`, `guest-summary` and `guest-cost` examples. The [seven-guest live append](GUEST_EXPANSION.md) uses the same isolated links and preserves all volumes for an independent replica audit.

| Link | Router address | Owner address | Owner port |
| --- | --- | --- | ---: |
| Owner 1 | 192.0.2.1/30 | 192.0.2.2/30 | 19101 |
| Owner 2 | 192.0.2.5/30 | 192.0.2.6/30 | 19102 |
| Owner 3 | 192.0.2.9/30 | 192.0.2.10/30 | 19103 |

The router's client listener is `127.0.0.1:19000`. Each owner listens on
its fixed link address and accepts the corresponding router source
address. These address checks assume isolated links and trusted guests.

Build for the Linux guest architecture from the locked dependencies.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example guest-load --example guest-summary \
  --example guest-usage --example disk-deltas --example disk-reopen \
  --example disk-receipts
```

Make the binaries available to the relevant guests. Commands below
assume they are on `PATH`. Only the explicit guest commands select these links. Start each service as a supervised process and wait for its
readiness address before proceeding. Stop owned processes with SIGTERM
and wait for exit at phase boundaries. Bound phase and recovery waits
and retain each guest's exit status, boot ID and logs.

## Write, lose an owner, and recover

`guest-load` uses deterministic 128 KiB blobs in batches of up to 16.
Its range is `FIRST COUNT`. Run router commands and client calls on the
router guest unless specified otherwise. Require exact successful
acknowledgements and bytes for each requested range.

1. **Seed.** Start `forge-service guest-owner /data/store PORT` on each
   owner with its port from the table. Start the router in a clean
   environment with `FORGE_MIRROR_ACKS=3 forge-service guest-router /data/actions`.
   Require `forge-service guest-health /data/actions` to report three
   responding members at generation 1. Run `guest-load seed 19000 0 32`
   and `guest-load verify 19000 0 32`.
2. **Owner process outage.** Keep owner 3's guest and link up with its
   service stopped. Restart the router against the same action volume
   using `FORGE_MIRROR_ACKS=2 forge-service guest-router /data/actions`.
   Health must show two responding members and exit unsuccessfully.
   Run `guest-load verify 19000 0 32`, `guest-load seed 19000 32 16`,
   and `guest-load verify 19000 32 16`. Require
   `forge-service repair-status /data/actions` to report 16 entries and
   2,097,152 logical bytes before restarting owner 3. Wait for full
   health and zero debt, then run `guest-load verify 19000 0 48`.
3. **Guest absent.** Stop owner 3's entire guest and leave it absent
   through this phase. Run the same two-ack router. Require health to
   fail with two responding members. Run `guest-load verify 19000 0 48`,
   `guest-load seed 19000 48 16`, and `guest-load verify 19000 48 16`.
   Require 16 pending entries and 2,097,152 logical bytes. Stop the
   services and preserve their volumes for the reboot phase.
4. **Reboot and rejoin.** Reboot into the same volumes. Start owners 1
   and 2 and the strict router as in step 1, leaving owner 3's service
   stopped until `repair-status` reports the same 16 entries at
   generation 1. Start owner 3 on its original volume, address and port.
   Poll health and repair status at intervals of at least one second.
   Require full health and zero debt within a fixed deadline, such as
   30 seconds from owner 3 readiness. Run `guest-load verify 19000 0 64`
   without any client writes or manual repair.
5. **Direct replica audit.** Stop the router and all guest-owner
   processes. After reboot, run `forge-service /data/store 19110`
   locally on each owner to reopen its store on loopback. On that same
   guest run `guest-load verify 19110 0 64`, then stop the owner.
   Require all 64 exact objects on each of the three volumes.
   This check bypasses router fallback.

In the recorded absent phase, port 19103 timed out and the health command
reported `one_unavailable`. The 16 new objects were acknowledged and
verified with 16 durable obligations still pending. After reboot, the
router reported the same backlog, logged 16 verified repair
completions, then reported full health and zero debt. Routed verification
read 8,388,608 logical bytes. The direct audit verified all 192 copies,
8,388,608 bytes on each owner. The recorded phases used timed starts and
samples, so they establish the observed state transitions without an
exact recovery duration.

## Guest block counter snapshots

If retaining disk image checkpoints, capture the role-labelled set after
all four guests have stopped cleanly. Keep the set together with the
phase logs so the authority and owner images refer to the same boundary.

For each guest and phase, use the kernel `stat` file for the dedicated
virtual disk backing that guest's mount. Set `stat` to that file and
`before`, `after` to separate regular snapshot files on another volume.
Keep each pair on the same guest, disk and boot. Bracket the phase with
the following commands and keep the raw snapshots along with the output.

```sh
sync
cat "$stat" > "$before"
# Run the phase and wait for its services to exit.
sync
cat "$stat" > "$after"
disk-deltas "$before" "$after" "$logical_bytes"
```

Use logical bytes 4,194,304 for seed, 2,097,152 for either degraded phase,
and 0 for recovery and audit. A zero denominator yields no amplification
ratio. Compare guest reads, writes and flush counts separately by role.
For example, owner 3 reported 4,763,648 guest write bytes and 62 flushes
in the recovery interval. The interval also includes filesystem and
service activity. These virtual block counters cannot establish physical device writes or power-loss durability.

### Separating initialization from foreground writes

One additional run used four Linux ARM64 guests (two vCPUs and 2 GiB each),
debug musl builds, kernel 7.3.9, one uncached 1 GiB virtual disk per guest
with full synchronization, and ext4 mounted with noatime. Run the build
above without `--release` for this profile. Use a separate fresh set of
store directories and strict three-copy acknowledgements.

1. Snapshot before directory creation and service startup. Enroll the
   triple. Run `guest-load seed 19000 0 64`, then
   `guest-load verify 19000 0 64`. Stop services before the second
   snapshot. Use 8,388,608 logical bytes.
2. Reboot with those volumes. Start the same services and wait for full
   health. Take the first synchronized snapshots with all services live.
   Run `guest-load seed 19000 64 128`, then
   `guest-load verify 19000 64 128`. Take the second synchronized
   snapshots before stopping services. Use 16,777,216 logical bytes.
   Require every owner's interval to cover both calls.

| Interval | Router writes (bytes) | Writes per owner (bytes) | Flushes per owner | Total writes / input |
| --- | ---: | ---: | ---: | ---: |
| Fresh directories, 64 blobs | 2,465,792 | 11,067,392 | 33 | 4.252 |
| Live services, 128 more | 0 | 17,653,760 | 32 | 3.157 |

The total includes all three replicas and the router. Each live owner
wrote 1.052 times the payload. These single intervals differ in size,
initial state and startup costs. They do not isolate a causal improvement
or predict sustained write amplification. After another reboot, direct verification matched all 192 blobs on each
reopened owner using the direct audit above.

## Independent disk reopen oracle

Use a separate private, empty directory on each mounted ext4 volume.
The fixture creates its own store and syncs a receipt after the selected
checkpoint. Set `checkpoint` to `base`, `churn` or `final`, and keep
the JSON outside the fixture directory on a volume available after
reboot.

```sh
disk-reopen seed "$oracle_dir" "$checkpoint" > "$seed_json"
# Reboot the guest and reopen the same volume and directory.
disk-reopen verify "$oracle_dir" "$checkpoint" > "$verify_json"
disk-receipts "$seed_json" "$verify_json"
```

The reopen check reconstructs expected objects and actions, checks exact
bytes, required absences and inventory, and verifies the checkpoint
receipt and durable owner identity. The receipt comparator requires
matching member IDs and checkpoint totals and distinct boot IDs.
Observed reopen receipts matched at `base` (32 objects, 3 actions),
`churn` (36, 3), and `final` (40, 4 on each of two guests).

This lab covers controlled process and guest unavailability, recovery
through separate ext4 volumes, and content verification after reboot.
Independent physical failure domains, power loss, sustained repair
traffic, and foreground latency and memory under contention remain
[production gates](PRODUCTION.md).
