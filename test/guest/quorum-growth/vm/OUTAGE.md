# Combined owner and voter outage profile

This opt-in ten-guest drill takes owner 6 and voter 3 offline together.
The control guest replaces both routers with the pair down, then brings
the owner and voter back in order. An orderly shutdown precedes a cold boot
of all ten volumes. This is a bounded correctness experiment on one
physical host.

## Fixed setup

Use the parent [ten-guest topology](../README.md#ten-guest-topology) and
its fixed slot addresses, initrd, network isolation and matched binaries.
Give each guest an empty ext4 disk for the fresh phase. Keep those ten
images in the same slot order for reopen. Preserve the build revision,
binary hashes, launcher output, slot-to-image map and serial logs. Use a
separate phase directory with empty serial log files for each boot.

Stage [boot.sh](boot.sh) as `run.sh` and the parent [runner](../run.sh) as
`growth.sh` in each phase's read-only guest share. In addition to the
ordinary ten-guest files, stage [outage.sh](outage.sh),
[outage-control.sh](outage-control.sh), [repair.sh](../repair.sh),
[debt.sh](../debt.sh), and [outage-evidence.sh](../outage-evidence.sh).
The fresh control guest invokes `growth.sh guest-repair`, which sources
the outage helpers. The cold control guest invokes `reopen.sh`, which
uses the two-copy policy and nine-object corpus when the mode marker is
present. Only fresh owner 6 and fresh voter 3 arm the outage, after
normal preparation and before startup. Their restart callback reopens
the same role data without changing the fresh-phase receipt or boot ID.

The supplied host launcher must implement the marker protocol below.
Stage `scale`, `Image`, `initrd`, `bin/` and `images/nodeN/disk.img` as
in the parent guide. From the directory containing both phase directories,
prepare the fresh run and invoke the reference launcher.

```sh
(
  set -eu
  umask 077
  cd fresh
  for marker in go stop outage-mode offline offline-confirmed rejoin-owner owner-confirmed rejoin-voter voter-confirmed; do
    test ! -e "bin/$marker"
    test ! -L "bin/$marker"
  done
  printf 'fresh\n' > bin/settings
  : > bin/outage-mode
  chmod 0444 bin/outage-mode
  ./scale 3
)
```

The guest sees `/host/outage-mode` as an empty regular file on the
read-only virtiofs share. Symlinks and nonempty markers fail preflight.
The affected roles reject stale handshake files before startup and reject
removed, replaced or out-of-order handshake files during the outage.
Keep all six handshake markers from the first request through terminal
shutdown. Publish markers atomically as empty regular files.

Require ten readiness receipts for the current phase before publishing
`go`. Match the expected slots and endpoints, and record one distinct
boot ID per guest. In particular owner 6 is `192.0.2.22:19106` and
voter 3 is `http://198.51.100.4:19203`. Preserve complete serial
logs and the control guest's `/data/evidence` directory on failure.

## Fresh fault and recovery

The repair profile seeds ID 255 in generation 1 and completes a weight-one
append. The control guest checks the committed CONFIG and a direct read of
the seed before requesting the fault. It checks the three voter identities
and a linearizable CONFIG fence before the outage. Publish each request
after its matching control event and the preceding confirmation.

| Control event | Request marker | Required role witness before confirmation | Confirmation marker |
| --- | --- | --- | --- |
| `fault_request stage=offline` | `offline` | Owner 6 and voter 3 both report `*_OFFLINE` with status 137. | `offline-confirmed` |
| `fault_request stage=owner` | `rejoin-owner` | Owner 6 reports `OWNER_REJOINED` with a different PID-and-birth pair. | `owner-confirmed` |
| `fault_request stage=voter` | `rejoin-voter` | Voter 3 reports `VOTER_REJOINED` with a different PID-and-birth pair and the original voter identity. | `voter-confirmed` |

Match each role witness to its fresh readiness slot, endpoint and boot ID.
The control guest checks voter membership and CONFIG again with two voters
after the disconnect and with three after rejoin. A confirmation that
arrives before the matching role transition is a failure.

1. Keep owner 6 and voter 3 down while both routers serve the existing
   seed and concurrently publish and verify IDs 256–263. Six of the eight
   new blobs are assigned to the affected triple. Require six committed
   repair obligations.
2. Keep the pair down while both routers are killed and reaped. Reopen
   on the same ports, 19000 and 19001. Verify all nine objects and actions,
   generation 2 and two acknowledgements. The outstanding six obligations
   must remain at the same snapshot revision across router replacement.
3. Reopen owner 6 on its original volume and keep voter 3 down. The
   runner allows a 45-second retry window and up to 90 status attempts
   for a monotonic drop from six repairs to zero. Individual status
   calls have their own 12-second cap.
4. Directly verify all 27 active copies of the nine objects with voter 3
   still down. Seven objects must belong to the incoming triple.
5. Reopen voter 3 with the original cluster and member identity. Require
   zero debt and unchanged CONFIG bytes and modification revision. Repeat
   routed verification and stop both routers cleanly.
6. Require the terminal repair marker, saved 33-row outage probe, bootstrap
   hash, growth result, and fresh `OUTAGE_CATALOG` and `OUTAGE_COPIES`
   summaries before `CONTROL_COMPLETE`. Publish `stop` after matching
   `CONTROL_COMPLETE phase=fresh` to control readiness and confirming
   both rejoin steps. Require role completion status 0 for owners and
   0 or 143 for voters. Require `FORGE_VM_EXIT=0` from each guest and a
   successful launcher exit before reusing any volume.

## Cold boot and offline validation

After the clean fresh exit, boot the retained images in the same slots.
Stage the same binaries and scripts in the new `reopen` directory. Leave
all handshake markers absent for this phase.

```sh
(
  set -eu
  umask 077
  cd reopen
  for marker in go stop outage-mode offline offline-confirmed rejoin-owner owner-confirmed rejoin-voter voter-confirmed; do
    test ! -e "bin/$marker"
    test ! -L "bin/$marker"
  done
  printf 'reopen\n' > bin/settings
  : > bin/outage-mode
  chmod 0444 bin/outage-mode
  ./scale 3
)
```

Before publishing `go`, require new boot IDs and all ten readiness
receipts for `reopen`. Each owner and voter emits an `OUTAGE_DISK`
receipt after validating the prior complete role and slot receipt on its
volume. Its previous boot ID must match the same slot's fresh boot. No
faults are requested in this phase. The control guest reuses the original
bootstrap, verifies unchanged active generation 2, exact routed reads on
ports 18101 and 18102, and exact copies on the pinned owners. Publish
`stop` after the matching `CONTROL_COMPLETE phase=reopen`. Require the
same terminal role and guest exit checks as in the fresh phase.

Run the [offline Rust verifier](../../../../native/service/examples/quorum-guests/README.md#ten-guest-owner-and-voter-outage)
from the repository root with `ROOT` pointing to the directory containing
`fresh/` and `reopen/`.

```sh
CARGO_BUILD_JOBS=1 cargo run --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example quorum-guests -- outage "$ROOT"
```

Each phase must contain `node1.log` through `node10.log` and `host.log`.
At shutdown the launcher must match the control guest's ready and complete
boot IDs before writing one
`LAN phase=PHASE boot=UUID slot=SLOT sent=N dropped=N retries=N` row for
each isolated network. Use the current phase, control boot ID and network
slots 1 through 3 in order. Keep fresh and reopen counters separate. The
reader rejects logs with swapped phases or unbound counter rows. It
relies on the launcher for disk attachment, network assignment and the
relative timing of the control and role events.
Require exit zero and schema `forge-quorum-outage-guests-v1`. The verifier
checks 20 distinct boots, nine role-volume receipts, the ordered outage
trace and 33 probe rows, bootstrap and placement agreement, and three
host switch rows per phase. Older outage captures without the fresh
catalog and copy summaries and the cold volume witnesses are rejected.
Keep failed captures with their diagnostics.

The retained complete capture contained six repairs across router
replacement at snapshot revision 29 and zero before voter rejoin at
revision 30. CONFIG remained at revision 7 through cold reopen. The
replay accepted nine objects, nine actions, 18 routed verifications and
27 direct copies, with 64,330 microseconds of first-CAS-write overlap.
All three switch networks recorded zero drops and zero retries in both
phases. These counts describe one fixture on one host. The overlap
measures client operations, and the switch counters measure packet sends.
Power loss, independent-host recovery and physical I/O costs require
separate evidence.

## Pending destination loss during prepare

Run `guest-batch-first` and `guest-stream-first` as separate ten-guest
trials. Each order starts with its own ten empty ext4 images and has a
fresh phase and a cold reopen. The [loopback procedure](../README.md#pending-destination-loss-on-loopback)
exercises the same protocol orders with process restarts inside one
guest. Here, the interrupted owner and voter run in separate guests, and
all ten volumes are then cold-booted on the same physical host.

### Stage both phases for one order

Use the build command in the [parent guide](../README.md)
with `--features guest-lab` and the matching guest architecture. Reuse the
[ten-guest topology](../README.md#ten-guest-topology), four binaries, and
[fixed setup](#fixed-setup) above. Build the pending-loss launcher on an
ARM64 macOS 14 or later host with the Swift toolchain and Apple
Virtualization.framework. It uses three isolated socketpair LANs.
Stage [pending-loss.sh](../pending-loss.sh) and
[reopen-pending.sh](reopen-pending.sh) in addition to the scripts above.
Keep [debt.sh](../debt.sh) on the cold share for its linearizable range checks.
Do not stage a traffic plan.

From the repository root, set `ROOT` to the already staged trial directory
containing `fresh/bin` and `reopen/bin`. Select one `ORDER` per directory.
The following adds the pending-loss inputs to the two private shares.

```sh
ORDER=guest-batch-first  # Use guest-stream-first in a separate trial.
(
  set -eu
  umask 077
  case "$ORDER" in guest-batch-first|guest-stream-first) ;; *) exit 2;; esac
  growth=test/guest/quorum-growth
  for phase in fresh reopen; do
    share="$ROOT/$phase/bin"
    for marker in go stop offline offline-confirmed rejoin-owner owner-confirmed rejoin-voter voter-confirmed traffic-plan outage-mode pending-order; do
      test ! -e "$share/$marker"
      test ! -L "$share/$marker"
    done
    install -m 0644 "$growth/pending-loss.sh" "$share/pending-loss.sh"
    install -m 0644 "$growth/vm/reopen-pending.sh" "$share/reopen-pending.sh"
    printf '%s\n' "$phase" > "$share/settings"
    printf '%s\n' "$ORDER" > "$share/pending-order"
    : > "$share/outage-mode"
    chmod 0444 "$share/outage-mode" "$share/pending-order"
  done
)
```

Build and sign the local lab executable from the repository root. Use an
empty `ROOT/scale` path and stage this binary as `scale` in both phases.

```sh
swiftc -O -target arm64-apple-macos14 \
  test/guest/quorum-growth/vm/host/main.swift \
  test/guest/quorum-growth/vm/host/PendingEvidence.swift -o "$ROOT/scale"
codesign --force -s - --entitlements test/guest/quorum-growth/vm/host/virtualization.plist "$ROOT/scale"
install -m 0755 "$ROOT/scale" "$ROOT/fresh/scale"
install -m 0755 "$ROOT/scale" "$ROOT/reopen/scale"
```

`outage-mode` is empty. `pending-order` contains exactly one
newline-terminated mode. Both must be regular files. The control guest
dispatches `sh /host/growth.sh "$ORDER"` on fresh boot and
`sh /host/reopen.sh "$ORDER"` on cold boot. Stage ten empty serial logs
per phase. Leave `reopen/images` absent and keep `fresh/images` until
both phases finish. Run the following in order.

```sh
(
  set -eu
  (cd "$ROOT/fresh" && ./scale 3 >host.log 2>host.err)
  ln -s ../fresh/images "$ROOT/reopen/images"
  (cd "$ROOT/reopen" && ./scale 3 >host.log 2>host.err)
)
```

The cold phase attaches the original files in their original slots.
Copies and APFS clones have different file identities and are refused.
The launcher checks the fresh attachment receipts before cold boot.
The cold phase uses no outage handshake markers.

Each phase has a 310-second launcher deadline and up to five additional
seconds for failure teardown. The control guest receives three vCPUs and
1,536 MiB. Each of the nine role guests receives one vCPU and at least
640 MiB, rising to the platform minimum if needed. With 640 MiB role
guests, the total guest allocation is 7,296 MiB before launcher and host
overhead. The controller can unmount and exit as soon as its completion
line is visible. The owners and voters wait for `stop`. After the VMs
stop, the launcher allows up to two seconds for complete terminal
console lines within the phase deadline.

To check the launcher state machine on macOS with synthetic events and
without starting guests, run the following from the repository root.

```sh
host_test=$(mktemp -d)
swiftc test/guest/quorum-growth/vm/host/PendingEvidence.swift \
  test/guest/quorum-growth/vm/host/PendingEvidenceTests.swift -o "$host_test/pending-host-tests"
"$host_test/pending-host-tests"
```

### Fresh and cold evidence

1. **Prepare and disconnect.** Start two-copy routers on 19000 and 19001.
   Seed ID 255 and its action, then prepare the weight-one destination
   triple 19104–19106 at generation 1. Require copying state, the
   acknowledged pending revision, and an empty worker claim. Keep
   source owners 1–3 up. After the linearizable three-voter fence and
   `fault_request stage=offline`, publish `offline`. Require exit 137
   witnesses from owner 6 (guest 7) and voter 3 (guest 10) before
   publishing `offline-confirmed`. Voters 1 and 2 must still return
   the prepared CONFIG.
2. **Trigger the abort.** The first acknowledged write is batch ID 256
   or ByteStream ID 257, according to the marker. The foreground write
   triggers the abort. The runner issues no operator abort and starts no
   copy worker here. Before writing the other five IDs, require active
   generation 1 on the original triple, a newer CONFIG revision, one
   abort, two objects, one action, and zero repairs. After all six
   writes, require seven objects and one action.
3. **Replace the routers and audit the source.** Keep owner 6 and voter 3
   down while both routers are killed and restarted on their original
   ports. The original owner processes keep serving in this phase. Check
   byte-identical aborted CONFIG, its revision, and the bootstrap hash.
   Read all seven IDs 255–261 directly on all three original pinned
   owners for 21 exact source copies. The probe also checks routed reads
   and completed upload status on the surviving placement.
4. **Retry the append with two voters.** Confirm owner 6 rejoined on its
   original store before running `guest-quorum-grow` for the same
   destination and weight. While voter 3 is still offline, require
   generation 2, unchanged ordered owner pins, all seven objects assigned
   to the destination triple, and 21 exact destination copies. Require
   14 routed reads, 14 completed write-status checks, and the seed
   action through both routers. Only then confirm voter rejoin and check
   the unchanged committed CONFIG bytes and modification revision.
   Require the matching `pending_loss_complete` line and
   `CONTROL_COMPLETE phase=fresh` before publishing `stop`.
5. **Cold reopen.** Require new boot IDs and nine matching
   `OUTAGE_DISK` receipts. The control guest checks all three voters,
   identical committed CONFIG bytes and revision, and the sealed zero
   debt count with no ticket rows. It checks both reopened routers on
   18101 and 18102, including 14 exact reads, 14 complete write-status
   replies, two seed action reads, and 21 direct copies on the pinned
   destination owners. Require `QUORUM_GROWTH_PENDING_REOPEN_COMPLETE`
   and `CONTROL_COMPLETE phase=reopen` before publishing `stop`.

### Audit the capture

Retain `node1.log` through `node10.log` and `host.log` for each phase,
the fresh control volume's `/data/catalog.conf` and `/data/evidence`,
and the launcher version, binary hashes and image-to-slot map. Keep
both failed and successful captures. From the repository root on a Linux
build host, run:

```sh
CARGO_BUILD_JOBS=1 cargo run --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example quorum-guests -- pending "$ROOT"
```

Audit each protocol order separately. Require exit zero, schema
`forge-quorum-pending-guests-v2`, `unique_boots=20`,
`matched_role_disks=9`, `launcher_bound_slots=10`,
`launcher_matched_disks=10`, `launcher_outage_witnesses=4`, and an
`audit.order` matching the marker. The
verifier binds the fresh timeline and exact probe receipts to the cold
bootstrap, CONFIG revision, ordered pins, and copy checks. It also
requires one bound switch receipt per network per phase with positive
send counts and zero drops. Before publishing `go`, the launcher records
the phase, order and all ten boot IDs with the device and inode of each
image file in slot order. Before confirming the three outage transitions,
it records the two exact stop and two exact rejoin lines it observed.
The reader compares these live host observations with the serial logs,
checks the same ten file identities across both phases, and still
requires the nine guest-written previous-boot receipts. Keep the original
host stdout from the trusted launcher. The receipt checks establish
consistency with that capture and assume its integrity.

Use `pending-legacy` in place of `pending` solely for historical
captures containing the three LAN rows per phase. The v1 result checks
the guest receipts within each slot and cannot detect substitution of a
complete same-slot log pair. Those captures do not establish launcher
slot provenance.

This profile exercises destination process loss before the copy worker
claims the prepare, foreground abort and retry, and an orderly cold boot.
The copies counted on the source and destination are separate checks.
The trial provides no power-loss, independent-host, or sustained
availability evidence.

### Recorded v2 trials

Both protocol orders passed on December 25, 2026. They used separate
ten-guest ext4 image sets on one physical ARM64 host with Linux
`7.3.9-0-virt` guests. The offline Linux replay passed all 54 verifier
tests and accepted both captures. It matched all ten original image files,
nine guest-written prior-boot receipts and four outage witnesses per
order. Across the two captures, 40 guest boot IDs were distinct. All
twelve phase-and-network receipts reported positive sends and zero drops.
An offline substitution check swapped both logs for owner 6, then both
logs for each of the three voters, between trials. With the original
host receipts, strict replay refused each substitution in both directions.
The [object and catalog results](../../../../docs/QUORUM_GROWTH.md#pending-destination-and-voter-loss)
cover the original assignment after router replacement, the append retry
and the cold readback.

The prior v2 stream-first attempt used the pre-fix launcher. Its fresh
console recorded four role witnesses followed by the controller's
completion and clean exit. The launcher rejected the early controller exit
before publishing `stop`, so that attempt produced no complete fresh
receipt and counts as a failed capture. The launcher used for the passing
runs accepts matching controller completion and exit in that order while
requiring the owner and voter roles to wait for `stop`. Historical v1
captures remain separate.

Build the four native executables from
`62c4f53124ea736fe27787c81a77035f0ea554ad` using the service manifest.
Build and sign the host `scale` launcher from
`1476811ba39f938eed8a4dec9eec41e01c1a0e0d` using the
[staging instructions](#stage-both-phases-for-one-order).

```sh
CARGO_BUILD_JOBS=1 cargo build --release --locked --offline \
  --target aarch64-unknown-linux-musl --features guest-lab \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  --example quorum-growth-probe --example quorum-probe --example quorum-guests
```

`quorum-guests` audited the saved logs in a separate Linux guest.
`quorum-probe` was staged with the growth probe. The recorded executable
and boot image SHA-256 digests identify the measured inputs.

| Input | SHA-256 |
| --- | --- |
| `forge-service` | `5f18e0b984f6379bee3df31af4d176cd020527cbe18723a14e9716765bd77c52` |
| `quorum-growth-probe` | `19f2dd06f6b614891112cbf33f6ae2f236b0083ba4571ee4e6bda5f0c98fae4c` |
| `quorum-probe` | `e2f04bf0fb5d27a4bee1d435e62a0e671af4b1eac11c79d1d3bec5791cb27862` |
| `quorum-guests` | `37accfb840eb955c79ebc63d9a9f4447944f7d23ac48523f852926470debb557` |
| `etcd` | `f9e274cfa45b4b4166165ea62972e2d3efb431de92befb0c57ad4c198649c648` |
| `etcdctl` | `7b27da84f32edb3bcb388d04fec30a771de586120d2df98470d120f05dd0a532` |
| `scale` | `db1d8612fd2d00a82966e9f56704af95d5dff81a85f73a6854b4aa66199b665b` |
| `Image` | `9704c5270982d8e4fabf85a9aa3a0457c130c582be47ec1b8396e784486a779a` |
| `initrd` | `6a19c41a1bf19195d0aef728cea9907b80e181084be5648ed009f7e9c9045a1b` |
