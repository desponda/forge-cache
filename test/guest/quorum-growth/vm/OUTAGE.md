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
