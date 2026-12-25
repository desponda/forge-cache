# Recover a large-object cluster with two acknowledgements

This opt-in profile uses one explicit `cluster` authority with dedicated
large owners on trusted Linux loopback. Three acknowledgements remain the
default. Two-ack operation is for a fixed placement. Keep `grow-live`,
owner replacement, edges and quorum routing outside this procedure.

## Start and record the layout

Use a build that includes large two-ack support on the authority and its
`repair-status` CLI. For a fresh lab, follow the [large-cluster setup](LARGE_CLUSTER.md#start-a-new-placement)
through owner startup. Use distinct private owner and action directories,
and a separate existing absolute `SCRATCH` directory with exclusive use.
The scratch filesystem must support `O_TMPFILE` and read-only reopen via
`/proc/self/fd`. Start all three original owners with `FORGE_LARGE_BLOBS=1`
and wait for readiness. Large owner inventory is optional for repair.

For the example triple, launch the authority as a separate process.

```sh
FORGE_CLUSTER_SPOOL_DIR="$SCRATCH" FORGE_MIRROR_ACKS=2 \
  FORGE_REQUIRE_EXISTING_STORE=0 forge-service cluster "$ACTIONS" 19000 19101,19102,19103
```

Use `FORGE_REQUIRE_EXISTING_STORE=0` only for initial setup. Save the
committed generation, full ordered triples, original ports, volume
identities, paths and feature settings. Keep early read fallback, local
replica verification and edge repair disabled. Keep the owners append-only.

Budget up to two 128 MiB scratch files on the authority, shared by
large reads, uploads and repair. At most one file is for background
repair. Foreground requests can be refused under pressure. Allow for
[separate owner staging, durable copies, index and headroom](LARGE_OBJECTS.md#capacity-and-transfer-cost).
Scratch limits describe logical file space. Check free blocks and inodes
on the intended mounts.

## During an owner outage

- For an exact CAS write, success requires either three pinned durable
  acknowledgements or two plus a committed repair row for the exact
  digest and length. Sealed large uploads can tolerate one confirmed
  transport disconnect before that owner's local replay starts. Timeouts
  and ambiguous disconnects can still fail the write. A second failure in
  that triple, a wrong pin or a malformed reply requires refusal. Allow
  for additional refusals under storage pressure.
- A failed or interrupted write can leave copies on some owners. During
  an omission, `QueryWriteStatus` requires two exact completed replies
  and matching durable debt to report completion. `FindMissingBlobs`
  can report a blob missing when two owners have it but there is no
  matching obligation. For an ambiguous write, verify status when
  possible and retry the same immutable upload from offset zero as needed.
- ByteStream can still serve a fully verified copy from a surviving
  owner. Use SHA-256, identity encoding and the default instance for
  blobs through 128 MiB. Batch calls keep the 3 MiB aggregate limit.
  `UpdateActionResult` requires all three copies of each verified output
  dependency, including file and log blobs and supported directory
  closure. A degraded CAS acknowledgement can therefore precede action
  publication. The 64 MiB cap on distinct output dependency bytes still
  applies. Check previously published actions through `GetActionResult`.

From the authority's Linux host, network namespace and effective user,
sample the running authority with the same build of the CLI.

```sh
forge-service repair-status "$ACTIONS"
```

Confirm the generation and track `entries` and `logical_bytes` by group.
The queue can hold 65,536 distinct digests with up to 8 TiB of logical
obligations. A new obligation at capacity is refused. Logical bytes sum
the object lengths once per digest. Check owner quota, free space and
transport errors separately. A status error leaves the queue state
unknown. Retry a busy sample at a slower interval and investigate
persistent errors. See [status fields and deadlines](REPAIR_STATUS.md).

## Restore the original owner

1. Confirm the old writer has exited and [verify the recorded mount and
   original volume](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store).
   Keep `payload.v1.seg`, `index.large.v1.redb` and the persisted member
   identity together. If the volume, pin or profile is wrong, leave
   that owner stopped and preserve its diagnostics.
2. Reopen on the same port with the original owner flags and limits.
   For the first owner in the example, use the following command. Also
   retain `FORGE_LARGE_INVENTORY=1` if that owner previously used it.

   ```sh
   FORGE_LARGE_BLOBS=1 FORGE_REQUIRE_EXISTING_STORE=1 forge-service "$OWNER1" 19101
   ```

3. Leave the authority running in two-ack mode. If the authority also
   needs recovery, stop and reap the old process, preserve the action
   volume and restart with the same scratch path, port and full committed
   triples in order. Set `FORGE_REQUIRE_EXISTING_STORE=1` and keep
   `FORGE_MIRROR_ACKS=2`. Strict authority startup can tolerate one
   disconnected endpoint across the placement. It requires the existing
   membership and action receipt.
4. Watch the affected group's obligations drain. The worker verifies the
   pinned copies, fills confirmed missing copies, checks the bytes again
   and durably retires the exact rows. Errors and incomplete verification
   leave work queued. After drain, read known acknowledged objects through
   the authority and directly from each assigned owner. Check full length,
   SHA-256, expected bytes and clean terminal status. Check an exact range,
   completed upload status and a known action. An empty queue alone gives
   no evidence about objects that never had an obligation.

## Roll back to three acknowledgements

Restore all original owners and pause client writes. Let in-flight writes
finish, then wait for a successful `repair-status` sample with the recorded
generation, zero entries in every group and zero logical bytes. Verify
known acknowledged data on all assigned owners. Stop and reap the two-ack
authority. Keep its action directory, membership, receipt and storage files
intact. Restart on the same scratch path and ordered placement with
`FORGE_MIRROR_ACKS=3` and `FORGE_REQUIRE_EXISTING_STORE=1`. Strict large
startup refuses outstanding debt at any size. Older standard debt readers
can also refuse an index that still contains a row above 16 MiB. Treat
either refusal as a recovery issue and use the compatible two-ack build
to inspect and drain the original ledger. Resume writes after checking
strict readiness and known blobs and actions.

## Verify in a disposable lab

Record a verified baseline write and action with all three owners up and
an empty queue. Stop one owner and acknowledge one known upload above
16 MiB. Check its exact `QueryWriteStatus` and verify one queued entry
of that length in the assigned group before and after a strict two-ack
authority restart. Confirm action publication fails while the dependency
has only two copies.
Exercise a second owner failure and require the new write to fail.
Restore the original owners, verify drain and check exact data on all
three copies. Repeat with a configured pressure limit and check refusals
and recovery. Use the [strict Linux checks](VERIFICATION.md#large-object-authorities)
as controls. These steps qualify process and volume recovery on one host.
