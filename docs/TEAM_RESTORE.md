# Copy and restore a stopped team cache

Use the Linux `team-copy` command for a coordinated, offline copy of
one complete [standard team installation](TEAM_CACHE.md). The installed
large profile has no supported backup or restore command. For a normal
restart with intact volumes, use `./team-cache stop` and `./team-cache start`.
For a single lost volume while the others are serving, use
[member replacement](QUORUM_REPLACE.md). Restoring the entire team
rewinds every role to the chosen recovery point. Writes acknowledged
after that cut are absent. The [standard team recovery rehearsal](TEAM_RECOVERY_REHEARSAL.md)
checks the same canaries after an executable rollback and an earlier
stopped restore.

## What to preserve

Keep a trusted record outside the copy of its content identifier, when
it was taken, the relevant client checkpoint, the ordered owners and
voters, current generation, placement, pending repairs, acknowledgement
policy and the exact binaries and kit version. Save known action keys and
their expected output digests. Use the [inventory](QUORUM_INVENTORY.md)
to record the published receipt and action sets while the clients and
maintenance are quiescent. An older internally consistent copy can have
a different identifier. The caller chooses which cut is current.

The copy includes the original bootstrap, completion markers, three
complete voter directories, three or six standard owners, and any
[per-owner reuse markers](TEAM_CACHE.md#enable-gap-reuse-on-one-stopped-owner).
It includes the empty extra claim directory for six owners. Preserve
the matching executables and user units separately. A team with an
append needs its extra target at reopen. Use
[compatible binaries](TEAM_UPGRADE.md#compatibility-and-support) for
the saved CONFIG format. After [turnover activation](QUORUM_TURNOVER.md#before-enabling),
record `receipt_serial` and the exact `marked_receipts` in the external
status record. Only v3-capable roles and tools can reopen that cut.
Keep retired disks outside this tree.

## Capture a stopped cut

Use an isolated rehearsal and an unprivileged account. Start with the
matching service and helper installed on every role. Prevent logins or
other automation from starting the team during the operation. Quiesce
clients and operators, require active placement, record status, and
stop the entire installation. Confirm all units have exited. Keep other
writers, mounts and manual role launches out of the tree. The matching
kit takes a shared lock on the bootstrap marker. A copy takes exclusive
locks on that marker and the state root. Earlier helpers and direct
processes can ignore these locks.

Set `BACKUP` to an existing, private directory with adequate space
on independent storage. Use clean absolute paths and a new name for
every cut. Run the following commands from the matching checkout.

```sh
ROOT=$HOME/.local/state/forge-team-cache
COPY=$BACKUP/team-cut-001
service=$HOME/.local/bin/forge-service
./team-cache status
./team-cache stop &&
  "$service" team-copy capture "$ROOT" "$COPY"
```

Require exit status zero and a single JSON record with schema
`forge-team-copy-v1`, operation `capture`, the expected `owners` count
and the `files` and `logical_bytes` totals. Keep its lowercase `sha256`
outside the tree as `EXPECTED` with the external record above.
The identifier covers relative paths, entry kinds, modes, file lengths,
contents and empty directories. It cannot establish when the cut was
taken or whether clients finished the builds you expected.

```sh
"$service" team-copy verify "$COPY" "$EXPECTED"
```

Keep the copy immutable. A successful verification reads the entire
tree and returns the same digest and totals. Restart the original
installation only after verifying the copy. Store any subsequent
recovery point separately.

## Restore without overwriting

In a separate isolated environment with the original service stopped,
install the matching binaries and units. Confirm all role starts remain
disabled during reconstruction. Use a new destination with an existing
private parent. If a verified tree must be renamed into the service path,
keep both names on the same mount and verify the activated tree again. Do not bootstrap, enroll, or start two copies of a catalog at
the same time. Never mix newer owners or voters into an older cut.
Set `EXPECTED` from the external record, independent of the copy.

```sh
NEW_ROOT=$HOME/.local/state/forge-team-cache
"$service" team-copy restore "$COPY" "$EXPECTED" "$NEW_ROOT" &&
  "$service" team-copy verify "$NEW_ROOT" "$EXPECTED"
```

Before accepting clients, start the backend and any required extra
target with the pool still stopped. Compare the original voter identities,
ordered pins, generation, route, receipt set, actions and outstanding
repairs against the external observation. A new global read revision
can be higher. On v3 also require the saved receipt serial and marked
set. If a mark is present, follow the turnover procedure before resuming
its retirement or cancelling it. A restored earlier cut may contain
receipts retired later. Treat the saved cut as the recovery point.
Restart inventory scans from `-`. Start the pool, require
current readiness, wait for repairs to drain and verify direct replica
bytes as well as known actions from a clean Bazel output base. Follow
the [installed acceptance checks](TEAM_ACCEPTANCE.md) before opening
the service. Recheck the archived tree separately. Once roles start,
their files may change.

## Refusals and cost

The root must be a private, owned directory. Directories are mode
`0700` and regular files are mode `0600` with a single link. The command
rejects unknown top-level entries, partial installations, missing
required files, links, devices and invalid markers. It counts at most
2,048 entries, depth eight and 512 bytes per relative path. Each file
is limited to 32 GiB and total logical file data to 64 GiB. Hashing
and copying stream one file at a time. Budget for multiple full reads
and assume the complete logical size can be allocated. A sparse WAL
may occupy less on disk.

The destination must be absent, even if an existing directory is empty.
The command checks the tree, stages privately, verifies the bytes, syncs
the result and publishes without replacement. An interruption may leave
a staging directory or a complete destination without a receipt. Stop
and inspect both. Discard an unconfirmed cut as a recovery candidate.
If an expected identifier was already recorded, verify against that
identifier and retain the source. Otherwise capture again to a new
path. A failed command by itself never establishes a recovery point.

A byte-for-byte copy can preserve pre-existing damage. Its digest
identifies the bytes. Strict reopen and application checks establish
compatibility and the expected catalog state. Online snapshots,
independent physical media failure, power-loss testing and automatic
freshness protection remain open.

## Installed v2 rehearsal

One ARM64 Linux systemd guest used a disposable 1,792 MiB ext4 volume,
etcd 3.7.5 and a six-owner installation. The service and helper came from
`78080aa4ce9896bcac7e3b04e3f443948406d399`. Three boots exercised two
different cuts of the same installation.

| Check | Observed outcome |
| --- | --- |
| Capture with the kit running | The command refused the held marker and left the destination absent. An independent marker lock produced the same refusal. |
| Quiescent capture | Both cuts had 21 files and 20 directories. Independent file, mode, length and digest lists matched. The later copy had 270,977,006 logical bytes and 5,591,040 allocated bytes. These are filesystem observations. |
| Wrong cut or existing destination | The earlier copy failed verification and restore against the later receipt. Existing empty and nonempty targets remained intact. |
| Full destination | A 2 MiB tmpfs returned `ENOSPC` without a final directory or success receipt. Retrying to ext4 succeeded. |
| Later cut | Cold reopen preserved generation 3, placement revision 41, six owner identities, three voter identities, 28 receipts and 10 actions. Two canary actions and 18 assigned copies matched. A fresh Bazel output base with uploads disabled saw six hits and zero local executions. |
| Earlier cut | Three repairs remained pending with three blobs absent on their intended owner. Starting the pool drained the queue. Both canary actions and all 18 assigned copies matched. |

The first attempt exhausted the fixture's planned headroom before
capture. The next reached activation but crossed a bind mount and
failed its inode check. The completed run used a larger fixture and
same-mount activation. It kept the source and both cuts for comparison.
This demonstrates the stopped procedure on one host. Independent volumes
and crash recovery after loss of power remain open.

## Historical v3 upgrade and restore rehearsal

Three boots on one ARM64 Linux systemd guest used disposable ext4, etcd
3.7.5 and six pinned owners. The older service came from `eb856104`.
The newer service used production sources at `422f444e`, before the later
turnover performance measurements.

1. With the old kit on v2, use the [turnover probe](QUORUM_TURNOVER.md#seed-and-record-a-baseline)
   to admit one 128 KiB control blob. Follow the [upgrade procedure](TEAM_UPGRADE.md#stop-and-install-b)
   to stop the older roles and reopen the same stores with the newer kit.
   Generation 3 and CONFIG revision 41 survived the binary change. Enable
   v3, admit three more blobs, then mark two of those receipts using their
   exact digests, sizes and creation revisions. Stop with the mark active.
2. On a cold boot, start the compatible backend with the pool stopped and
   compare the saved status and inventory. In the disposable rehearsal,
   the old binary's `quorum-status CONFIG` and `quorum-pool CONFIG PORT`
   exited 1 with `catalog placement does not match the pinned history`.
   The old pool emitted no readiness and released the listener on exit.
   Start the newer pool and verify all four admitted blobs. Stop the kit,
   follow [stopped capture](#capture-a-stopped-cut) and verify against the
   external receipt. Capture and verify agreed on 21 files and 272,549,870
   logical bytes. The copy's file modes, lengths and digests matched the
   stopped source.
3. On the third boot, [restore to a new root](#restore-without-overwriting)
   and compare before starting the pool. The restored catalog had CONFIG
   revision 56, receipt serial 2 and both exact marked receipts. It kept
   32 receipts, 10 action rows, six owner identities, three voter identities
   and zero repair debt. All four added blobs and two canary actions read
   back through the pool. All 18 assigned canary copies verified directly,
   totaling 985,104 bytes.
   A duplicate upload for a marked blob still failed. [Cancel the mark](QUORUM_TURNOVER.md#mark-then-retire-or-cancel)
   at revision 56. CONFIG advanced to 57 and serial to 3, with generation
   3, the receipt and action rows, and the pins unchanged. The duplicate
   upload succeeded, and the old status and pool commands still refused.

This trial covers an offline cut and cancellation on one physical host.
Retirement, sweep, power-loss recovery and recovery on independent hosts
remain outside this observation.
