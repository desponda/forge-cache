# Recover a native Forge volume

Use this procedure to reopen an existing Linux volume after a mount
failure, storage error or restart. Keep client writes paused until the
mount and known data have been checked. For Kubernetes claim binding,
stopping the StatefulSet and restoring a snapshot to a separate claim,
follow [the Helm procedure](OPERATIONS.md#reopening-a-volume).

## Verify the mount before opening a store

1. Stop automatic starts for the affected deployment. Confirm that the
   old writer has exited and that the storage layer has fenced any old
   attachment. If the writer or attachment cannot be accounted for,
   leave the replacement stopped.
2. Compare the intended volume with the mount as seen from the service's
   mount namespace. Use the previously recorded volume or claim identity,
   filesystem, mount point, store path and role. For a bind mount, also
   check the mounted subtree. A path name, device name, filesystem UUID
   or set of store file names alone cannot distinguish every valid store
   from a clone or wrong attachment.
3. On Linux, inspect the exact mount point first. A successful lookup by
   store path alone can describe the underlying root filesystem if the
   intended mount is absent. Then check the filesystem that actually
   contains the store and each expected file. Use the actual absolute
   paths for `VOLUME_MOUNT` and `STORE_DIR`.

   ```sh
   findmnt --mountpoint "$VOLUME_MOUNT" -o TARGET,SOURCE,FSTYPE,FSROOT,OPTIONS
   findmnt --target "$STORE_DIR" -o TARGET,SOURCE,FSTYPE,FSROOT,OPTIONS
   df -P "$STORE_DIR"
   df -Pi "$STORE_DIR"
   ```

4. Require the expected, writable filesystem and directory permissions
   for the service account. Require the segment `payload.v1.seg` and
   the index for the recorded profile to be regular files on that
   mount. Standard volumes use `index.v1.redb`. The
   [dedicated large owner](LARGE_OBJECTS.md#recover-a-stopped-owner)
   uses `index.large.v1.redb`. The segment may be empty. A cluster
   authority also requires its committed
   `placement.v1` and `members.v1` from the same action directory.
   Check for unexpected symlinks, nested mounts and changes in the
   mounted subtree before launch.

| Finding | Action |
| --- | --- |
| Expected mount missing, wrong source or read-only attachment | Keep the service stopped. Correct the attachment through the storage operator and repeat the checks. |
| Store path missing, empty or missing one persistent file | Treat it as a wrong or incomplete volume until verified. A normal owner start can initialize a new native store when both files are absent. |
| Unexpected initialized directory | Preserve it and its logs. Confirm which volume the last known-good writer used before mounting or opening either directory. Keep the stores separate. |
| Known-good stopped snapshot selected | Restore and verify it on an isolated volume. Keep the segment and index from the same stopped revision. For an authority, include the committed placement, membership, action index and repair obligations from a coordinated recovery point. Record which acknowledgements came after that point. |

Set `FORGE_REQUIRE_EXISTING_STORE=1` when the serving owner or cluster
authority must reopen an existing volume. With a compatible binary this
requires both regular store files for the selected profile at every
start. A non-retaining owner requires its persisted member ID in
either format. For an authority, committed `placement.v1` and
`members.v1` must agree with the membership receipt in
the action index. A legacy store without the required owner ID or a
matching authority receipt fails strict startup. Keep the volume stopped
and confirm its provenance before planning a separate migration or
enrollment.

For Helm, `storage.requireExistingStore=true` enables the read-only init
check and sets the variable on the serving owner. Use an image with
strict-open support and `/bin/sh`. The init check alone only verifies
file presence and basic readability. Continue to check volume identity,
mounted paths and known data. Use the last working quotas and feature
settings on reopen. [Native settings](NATIVE_CONFIG.md#storage-owner-and-router-action-store)

The stock Helm init check expects the standard file pair. Reopen a
large volume on its dedicated direct owner with
`FORGE_LARGE_BLOBS=1` and `FORGE_REQUIRE_EXISTING_STORE=1`. Confirm the
mount and save the stopped pair before launch. Large-volume suffix
recovery can run before the serving owner checks its persisted identity.

## Recover from capacity refusal or a write fence

- **Quota or sampled reserve refusal.** `RESOURCE_EXHAUSTED` alone
  does not diagnose a full filesystem. Compare the charged segment and
  metadata quotas with actual free blocks and inodes. The
  [owner reserve](SPACE.md) is a sampled admission check. Leave room for
  the index, its recovery and maintenance, and filesystem overhead.
- **ENOSPC or segment write/sync error.** Observe whether the service is
  still serving reads, then stop it before recovery. A failed append
  can leave an unpublished suffix and fence further segment writes
  until reopen. Restore headroom through the supported volume expansion
  procedure or cleanup of unrelated files under their own retention
  policy. Raising a Forge quota does not create filesystem space.
- **Index I/O failure during a mutation.** Preserve the diagnostic and
  the complete stopped volume. redb can fail while writing pages before
  commit or while flushing a commit. Both failures fence the index and
  request a restart on a serving owner or authority. A failed or
  disconnected request may have committed if it reached commit.
  After correcting the storage problem, reopen the same volume and
  check the authoritative state before retrying interrupted uploads,
  action updates or maintenance. Ordinary quota and input refusals do
  not request a restart.

Save logs, the mount record and any known digest and action ledger before
touching the store. Keep the two native files together. Leave manual
truncation, index deletion and file substitution out of the recovery
procedure. Preserve a stopped recovery copy before any operation that
can truncate the segment.

- **Standard volume.** If the verified volume reopens with an
  unpublished suffix still charged against quota, the supported
  [offline trim procedure](CLI.md#offline-owner-maintenance) requires
  the owner stopped and a successful audit of the store. Live chunks
  remain referenced. Missing or damaged indexes require separate
  recovery.
- **Large volume.** The compatible owner checks a pending suffix during
  exclusive open. It verifies the committed CAS prefix against the
  recovered index, then truncates and syncs the suffix only after
  validation succeeds. Opening a clean segment skips that payload
  scan. The offline trim procedure does not accept the large index.
  If reopen rejects the prefix or automatic truncation or sync fails,
  leave the volume stopped and keep the recovery copy and logs. Follow the
  [large-owner runbook](LARGE_OBJECTS.md#recover-a-stopped-owner) before
  retrying clients.

## Distinguish owner loss from authority loss

- **Original owner volume available.** Reopen it with the same identity
  and port. For a standard volume, use
  `FORGE_REQUIRE_EXISTING_STORE=1 forge-service DIR PORT`. For a large
  volume, use the [dedicated owner runbook](LARGE_OBJECTS.md#recover-a-stopped-owner).
  Restart a cluster
  authority with
  `FORGE_REQUIRE_EXISTING_STORE=1 forge-service cluster ACTION_DIR PORT P1,P2,P3 ...`
  using the original ordered groups and flags. Start verified owners
  before their router when recovering a stopped cluster. A known
  returning owner can receive automatic repair for durable obligations
  recorded by the authority.
- **Owner volume lost or unusable.** A payload segment alone cannot
  reconstruct its owner index. With an intact authority and two valid
  survivors in the affected triple, use the documented offline
  [mirror replacement procedure](VERIFICATION.md#replacing-a-mirror).
  It uses `forge-service rebuild ACTION_DIR PORT SOURCE_A SOURCE_B EMPTY_DIR`
  under the maintenance fences and publishes a new pinned member.
  Bytes absent from both survivors still require another trusted source.
  Keep the retired volume and any partial replacement isolated.
- **Authority metadata lost or unusable.** A surviving CAS owner does
  not reconstruct the action index, membership history or repair
  obligations. Keep action service and degraded writes paused and
  recover from a known consistent backup, or escalate the missing data
  to the operator who owns the recovery decision. Do not use `enroll`
  to recreate membership or promote `members.pending`. The
  [membership receipt](MEMBERSHIP_RECOVERY.md#action-database-receipt)
  depends on the surviving action index. A coordinated rollback of
  metadata can pass its checks. Compare the recovered generation,
  owner set and acknowledgement ledger to the known recovery point.
  Existing strict edges may continue CAS against their pinned owners
  while the authority is down. See [edge behavior](EDGE.md).

## Verify before resuming client writes

1. Check startup logs and, on a single owner at port 9092, run
   `forge-service check`. In a normal cluster run
   `forge-service inspect-cluster "$ACTION_DIR"`,
   `forge-service cluster-health "$ACTION_DIR"`, and
   `forge-service repair-status "$ACTION_DIR"`. Compare membership and
   live pinned identities to the expected layout. The live status
   command requires the active authority on the same host, namespace
   and effective UID. Review pending entries and explicitly resolve
   unexpected debt before returning to normal operation.
2. Fetch known CAS objects by digest and verify exact bytes. In a
   clustered recovery check the affected replicas directly, because a
   successful routed read can come from a survivor. Verify known
   action results and their referenced outputs. The
   [synthetic restore check](OPERATIONS.md#verify-restored-data) uses a
   fresh client output base with uploads disabled so a fallback build
   cannot recreate the expected entry.
3. Exercise a bounded synthetic write and readback on the recovered
   service under the intended acknowledgement policy, then monitor
   space, write errors and repair progress as traffic returns. For a
   broader cluster check, use one [bounded scrub walk](SCRUB.md) at a
   time. On a dedicated large owner, verify directly against the
   recorded acknowledgement ledger.
   A health probe checks reachability and identity. An empty repair
   queue only accounts for recorded work. Neither examines every
   durable object, and even a scrub cannot discover an object absent
   from every inventory without an independent ledger.

The [guest disk lab](GUEST_DISKS.md) demonstrates restart and verified
repair on separate ext4 volumes on one physical host. Use its
`guest-owner`, `guest-router` and `guest-health` commands only in that
isolated lab with a `guest-lab` build. The current
service has no metadata quorum or automatic authority failover.
Process loss and [index sync fault tests](VERIFICATION.md#index-sync-failures)
cover specific restart boundaries. Real filesystem exhaustion, power
loss, independent physical failure domains and sustained recovery under
load remain [production gates](PRODUCTION.md).

## Full disk drill

Use only a new, disposable guest data disk. Keep the boot disk, logs,
binaries and all other data on separate filesystems. Never fill a live
volume. The `pressure-reopen` Rust example drives the real Store API.
The operator controls available space outside the binary.

Build the example with the [verification commands](VERIFICATION.md#persistent-volume-recovery).
Copy it to the guest's boot filesystem. In the recorded run, a dedicated
64 MiB raw image was formatted as journaled ext4 with 4096-byte blocks,
zero reserved percent and lazy inode and journal initialization disabled.
Linux 7.3.9 on ARM64 mounted it with `noatime` at `/data`. The guest
used an uncached virtual block attachment with full synchronization.
Keep this same image through four cold boots. Sync and unmount the data
filesystem before each shutdown.

1. On the first boot create an empty `/data/store` and run
   `pressure-reopen seed /data/store`. Keep the JSON report outside the
   data disk. It records the member ID, 16 deterministic 128 KiB blobs
   and an action referencing a seeded blob.
2. On the next boot check the mount and the fixture marker
   `/data/store/pressure-reopen.v1`. With no other writers, measure
   available KiB using `df -k /data`. Write a new filler file alongside
   the store with `floor((available_KiB - 1024) / 4)` full 4096-byte
   blocks, sync and recheck free space. Run
   `pressure-reopen refuse /data/store`. A successful append, an error
   other than Linux ENOSPC or damage to the known data fails the drill.
3. On the third boot truncate only the fixture filler file to zero,
   sync and verify the headroom. Run `pressure-reopen recover /data/store`.
   This checks the earlier data, trims the unpublished suffix and
   retries the same 2 MiB payload.
4. On a fourth boot run `pressure-reopen verify /data/store`. Compare
   all four reports. Require the same member ID, exact payloads and
   action and a writable handle after recovery.

Two local runs gave the following byte counts.

| Phase | Committed segment | Apparent segment | Reserved tail | Blobs | Actions |
| --- | ---: | ---: | ---: | ---: | ---: |
| Seed | 2,097,152 | 2,097,152 | 0 | 16 | 1 |
| Refuse | 2,097,152 | 3,145,728 | 2,097,152 | 16 | 1 |
| Recover | 4,194,304 | 4,194,304 | 0 | 17 | 1 |
| Verify | 4,194,304 | 4,194,304 | 0 | 17 | 1 |

Exactly 1,048,576 bytes were available at refusal. The segment append
returned errno 28 and fenced the handle against further appends. It
charged the entire attempted append, even though only 1,048,576 bytes
became visible beyond the committed boundary. The recovery step trimmed
those 1,048,576 bytes. Different filesystems can expose a shorter or
empty suffix. These are application and file lengths. Device write
amplification, unclean power loss and cross-host recovery need separate
measurements.
