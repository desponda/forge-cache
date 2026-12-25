# Combined owner and voter outage profile

This opt-in profile extends the ten-guest drill with a simultaneous owner 6
and voter 3 outage, a cold reboot, then ordered recovery. It is a bounded
correctness experiment on one physical host. It does not establish independent
host failure tolerance, power-loss durability, production availability, or
performance. The profile has not yet been run end to end; the counts below are
acceptance criteria, not reported results.

## Fixed setup

Use the ten-guest topology, fixed slot addresses, matched binaries and host
isolation described in the parent [guest lab guide](../README.md#ten-guest-topology).
Keep the same six owner slots, three voter slots, and one control slot in both
phases. Give every guest its own empty ext4 disk for the fresh phase. Retain
the exact disk images, guest mapping, source revision, binary hashes, launcher
outputs and serial logs for the cold phase. Use fresh phase directories and
fresh host signal files; do not reuse `go`, `stop`, or outage handshake files.

Stage the normal ten-guest scripts and executables from one checkout. The
profile additionally needs `vm/outage.sh` and `vm/outage-control.sh` on the
read-only `/host` share. The control path sources both helpers and invokes
`growth.sh guest-repair`; ordinary mode continues to invoke `growth.sh guest`
and does not source the outage helpers. The owner 6 and voter 3 role scripts
arm only in the opted-in fresh phase, after their normal preparation and
before startup. Their restart callback strictly reopens the same role data,
keeps the original fresh-phase receipt and identity, and does not run prepare
or change phase. All other guests use their normal lifecycle.

Opt in independently for each boot. In the fresh phase directory, stage the
same `scale`, `Image`, `initrd`, `bin/`, and `images/nodeN/disk.img` inputs as
the standard launcher. Set the phase file, create an empty regular marker
named `outage-mode` in the host `bin/` share, and confirm handshake and
launcher signals are absent:

```sh
umask 077
printf 'fresh\n' > fresh/bin/settings
: > fresh/bin/outage-mode
chmod 0444 fresh/bin/outage-mode
test ! -e fresh/bin/go && test ! -e fresh/bin/stop
for marker in offline offline-confirmed rejoin-owner owner-confirmed rejoin-voter voter-confirmed; do
  test ! -e "fresh/bin/$marker"
done
(cd fresh && ./scale 3)
```

The guest sees it as `/host/outage-mode` on the read-only virtiofs mount. The
boot dispatcher validates that it is an empty, non-symlink regular file and
selects `growth.sh guest-repair` only when it is present. Without the marker,
the existing `guest` path remains the default. Before the cold boot, create a
new empty `outage-mode` marker in the cold phase's `bin/` share using the same
permissions. The marker is a mode selector, not a handshake: never stage any
of `offline`, `offline-confirmed`, `rejoin-owner`, `owner-confirmed`,
`rejoin-voter`, or `voter-confirmed` before either boot. Those handshake files
are created atomically by the host only in response to control requests and
remain present until the phase ends.

Start the fresh phase with `settings` containing exactly `fresh`, no `go` or
`stop` file, and the marker present. Require the usual ten `*_READY` receipts
with matching phase and boot IDs before atomically publishing `go`. The
control guest runs the repair profile. Its owner 6 and voter 3 receipts must
bind to their fixed endpoints (`192.0.2.22:19106` and
`http://198.51.100.4:19203`). Preserve the complete serial logs and the
control guest's `/data/evidence` directory if any step fails.

## Outage and cold recovery sequence

The repair profile writes nine objects, IDs 255 through 263, under generation
2 with two acknowledgements. It begins the paired stop only after the
committed route is recorded and the direct pre-outage read succeeds. It checks
the three voter identities and a linearizable CONFIG fence before the outage.
The host publishes empty regular request markers in this exact order and
waits for the corresponding terminal role witness before publishing each
confirmation marker:

| Request marker | Required role witness before confirmation | Confirmation marker |
| --- | --- | --- |
| `offline` | owner 6 and voter 3 both report `*_OFFLINE`, with status 137 | `offline-confirmed` |
| `rejoin-owner` | owner 6 reports `OWNER_REJOINED` with a new PID and process birth identity | `owner-confirmed` |
| `rejoin-voter` | voter 3 reports `VOTER_REJOINED` with a new PID and process birth identity | `voter-confirmed` |

Do not publish a request ahead of the preceding confirmation. The role
processes keep their original guest boot ID and phase `fresh`; the restarted
daemon identity must differ from the stopped daemon. The control helper also
fences the voter roster and checks that CONFIG and member identities are
unchanged. Wait for `CONTROL_COMPLETE` and all ten successful guest exits.
Retain the fresh volumes and logs.

The fresh phase performs the following recovery sequence:

1. Stop owner 6 and voter 3 together. Keep both down while the control guest
   proves the remaining two-voter quorum can serve and records six pending
   repair obligations.
2. Stop and restart both routers while owner 6 and voter 3 remain down.
   Reopen checks must still report all nine objects and actions, generation
   2, two acknowledgements, and six pending repairs.
3. Publish `rejoin-owner` and confirm owner 6's strict same-volume reopen.
   Leave voter 3 down. Wait for the repair count to fall monotonically from
   six to zero within the runner's 45-second repair deadline.
4. With voter 3 still down, directly read all nine objects from all three
   owners. Require 27 exact copies and seven objects assigned to the incoming
   owner group.
5. Only after that direct audit succeeds, publish `rejoin-voter`; confirm
   voter 3 reopened with the original cluster and member identity. Require
   zero repair debt and unchanged committed CONFIG and revision.
6. Run the final fresh-phase routed verification, stop the routers and all
   roles cleanly,
   then require `CONTROL_COMPLETE`, one completion receipt per role, and
   `FORGE_VM_EXIT=0` from every guest.

After the fresh repair profile completes and all ten guests exit cleanly,
cold-boot those same volumes in the same slots. Stage the same `scale`,
`Image`, `initrd`, scripts, and executables into a new phase directory. Set
`settings` to `reopen`, create a new empty `outage-mode` marker, and keep
`go`, `stop`, and handshake files absent before launching:

```sh
printf 'reopen\n' > cold/bin/settings
: > cold/bin/outage-mode
chmod 0444 cold/bin/outage-mode
test ! -e cold/bin/go && test ! -e cold/bin/stop
for marker in offline offline-confirmed rejoin-owner owner-confirmed rejoin-voter voter-confirmed; do
  test ! -e "cold/bin/$marker"
done
(cd cold && ./scale 3)
```

Require new guest boot IDs and all normal owner and voter readiness receipts
before publishing `go`. The marker selects the `guest-repair` control path in
this phase too, so the control guest runs the strict cold verifier for the
nine-object repair corpus. Do not request another outage during cold
verification; the outage helpers are armed only in the opted-in fresh role
startup. The subsequent cold boot reopens the repaired state and repeats strict
catalog, routed, and direct verification. It demonstrates persistence across
an orderly shutdown and new kernels. Do not describe it as power-loss or
independent-host recovery.

## Acceptance evidence

The run is valid only when all expected receipts, exit statuses, identities,
and exact byte verification agree. Preserve both phases' per-guest serial
logs, launcher stdout and stderr, marker directory snapshots, source revision,
binary hashes, slot-to-volume map, and the control guest evidence directory.
At minimum, combined fresh and cold control evidence must show:

| Check | Expected evidence |
| --- | --- |
| Catalog | generation 2, acks 2, nine objects, nine actions, unchanged committed revision |
| Fresh outage with pair stopped | after both routers restart, routed verification covers all nine objects; six repair obligations remain |
| Fresh phase after owner 6 returns, voter 3 still stopped | repair debt reaches zero without increasing; direct audit reports 27 copies and seven incoming-group assignments |
| Fresh phase after voter 3 returns | original voter identity, zero debt, unchanged CONFIG bytes and revision |
| Cold phase | strict reopen verifies generation 2, nine objects and actions, routed reads, and 27 direct copies with exact payloads |
| Final state | routed verification succeeds; all role exits and guest supervisor exits are successful in both phases |

These are required observations for a future run, not evidence that the
profile has passed. A missing receipt, unexpected marker, identity change,
failed read, debt increase, timeout, or nonzero exit invalidates the run.
Keep such a run and its logs as a failure; do not replace it with a successful
retry without retaining both records.
