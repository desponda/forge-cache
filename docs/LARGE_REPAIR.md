# Recover a large-object cluster with two acknowledgements

This opt-in profile uses one local authority with dedicated large owners
on trusted Linux loopback. Three acknowledgements remain the default.
The commands below use the explicit `cluster` authority. The
[local launcher](LOCAL_CLUSTER.md#use-dedicated-large-owners) can supervise
the original triple and the authority under the same two-ack policy.
Owner replacement, edges and quorum routing are outside this profile.

## Start and record the layout

Use the same build of `forge-service` for the authority, owners and
operator commands. For a fresh lab, follow the [large-cluster setup](LARGE_CLUSTER.md#start-a-new-placement)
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
identities, paths and feature settings. Keep early read fallback and
edge repair disabled. This drill uses streamed checks. Optional
[verification at the owner](LARGE_ROUTER.md#opt-in-to-action-dependency-verification)
affects only action lookups. Keep the owners append-only.

Budget up to two 128 MiB scratch files on the authority, shared by
large reads, uploads, repair and growth. At most one file is for background
work. Foreground requests can be refused under pressure. Allow for
[separate owner staging, durable copies, index and headroom](LARGE_OBJECTS.md#capacity-and-transfer-cost).
Scratch limits describe logical file space. Check free blocks and inodes
on the intended mounts.

## During an owner outage

Use SHA-256, identity encoding and the default instance. In steady
two-ack mode a write needs three exact pinned durable acknowledgements
or two plus a committed repair row for the exact digest and length.
The only eligible omission is a socket refusal or reset classified
locally by the authority. The following checks apply with one eligible
disconnect in the assigned triple.

| Request | Evidence required with one owner disconnected |
| --- | --- |
| Buffered ByteStream `Write`, through 16 MiB | Two complete write acknowledgements with the exact committed size and a durable matching repair row. |
| Sealed ByteStream `Write`, above 16 MiB through 128 MiB | The same evidence, and the authority must observe the disconnect before it submits any scratch replay read for that peer. A reset during replay can leave an ambiguous write and requires refusal. |
| `BatchUpdateBlobs`, up to 3 MiB aggregate | Two complete owner replies with a successful outcome for the requested digest and size, plus matching debt for each acknowledged item. Check each item even if the RPC succeeds. An item-level quota refusal leaves that item failed and creates no ticket for it. |
| `QueryWriteStatus` | Two clean `complete=true` replies with the exact committed size and a matching existing repair row. A missing row yields `NOT_FOUND`, including for a previously strict or repaired upload when an owner later disconnects. This query never queues repair. |
| `FindMissingBlobs` | A digest counts as present only if both owners omit it from their missing lists and a matching repair row exists. Either explicit miss or an absent ticket puts it in the result's missing list. |

A cooldown hint, a wire `UNAVAILABLE`, any deadline expiration or local
admission pressure cannot substitute for a classified disconnect. A
second disconnected peer, a wrong pin or a contradictory terminal reply
fails the affected proof. A reachable owner reporting an incomplete
upload yields `NOT_FOUND` on `QueryWriteStatus` even with debt. With
all three owners reporting completion at the exact size, that query
needs no repair row.

A failed or interrupted write can leave physical copies. Query the same
upload resource, and retry the same immutable bytes from offset zero
when completion cannot be confirmed. Buffered and sealed writes spend
ingress and replica replay time from the same request budget, including
time reserved for committing a repair row. A deadline can expire while
a storage commit is running. Check the outcome before treating a timed-out
request as absent. A verified `Read` can still serve
from a surviving owner when a status or presence check cannot confirm
the write. Status and presence check metadata. Use a full read to
validate the bytes.

`UpdateActionResult` requires all three verified copies of each output
dependency, including file and log blobs and supported directory closure.
A degraded CAS acknowledgement can therefore precede action publication.
The [large action limits](LARGE_CLUSTER.md#publish-and-read-action-results)
apply in both policies. Check previously published actions through
`GetActionResult`, which verifies dependencies from surviving copies.

From the authority's Linux host, network namespace and effective user,
sample the running authority with the same build of the CLI. Keep
`FORGE_CLUSTER_SPOOL_DIR` and dashboard enablement in the serving process
environment only.

```sh
forge-service repair-status "$ACTIONS"
```

Confirm the generation and track `entries` and `logical_bytes` by group.
The queue can hold 65,536 distinct digests with up to 8 TiB of logical
obligations. A new degraded write that needs another row at capacity
returns `RESOURCE_EXHAUSTED` when it reaches the ledger limit. Both
surviving owners may already hold the bytes. With one eligible omission
and both survivors confirming the object, `QueryWriteStatus` returns
`NOT_FOUND` if the matching ticket is absent. An exact retry can reuse
an existing row if the owner proofs still pass. Healthy
three-copy writes need no new row. Restore the original owner and let
repair retire work before retrying new degraded writes.
Logical bytes sum the object lengths once per digest. Check ledger
occupancy, owner quota, free space and transport errors separately.
A status error leaves the queue state unknown. Retry a busy sample at
a slower interval and investigate persistent errors.
[Status fields and deadlines](REPAIR_STATUS.md)

## Restore the original owner

For a managed owner, let the [launcher retry the original
store](LOCAL_CLUSTER.md#recover-from-a-managed-owner-exit). Use the owner
command below only for a separately managed process.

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
   locally classified disconnected endpoint across the entire placement.
   It requires the existing membership and action receipt. For a
   supervised restart, use the original launcher command and bring the
   external owners back first.
4. Watch the affected group's obligations drain. The worker verifies the
   pinned copies, fills confirmed missing copies, checks the bytes again
   and durably retires the exact rows. Errors and incomplete verification
   leave work queued. After drain, read known acknowledged objects through
   the authority and directly from each assigned owner. Check full length,
   SHA-256, expected bytes and clean terminal status. Check an exact range,
   completed upload status and a known action. An empty queue alone gives
   no evidence about objects that never had an obligation.

## Append a triple while serving

Keep the existing authority, listener, action volume, scratch lease
and two-ack configuration in service throughout the append. The
[local recovery exercise](LARGE_RECOVERY_EXERCISE.md) walks through
refusal with debt, repair, retry on the same authority and strict reopen.

Before changing the serving route, the authority checks for pending repair
and asks every committed and incoming owner for a pinned inventory page.
A failed check leaves the steady two-ack policy in effect. The authority
checks the ledger again while excluding new tickets and checks the control
connection after that wait. An owner can still fail after the probes. Once
the bridge starts, writes need all three owners until publication or abort.

1. Restore every committed owner. Require a successful
   `repair-status "$ACTIONS"` for the current generation with zero
   entries and zero logical bytes in every group. Verify that the
   committed owners are reachable on their pinned identities. Every
   original and incoming owner must have `FORGE_LARGE_BLOBS=1` and
   `FORGE_LARGE_INVENTORY=1` for the copy walk.
2. Start one incoming triple in fresh private owner directories on
   distinct unused loopback ports. Follow the [large-cluster owner setup](LARGE_CLUSTER.md#append-a-triple-while-serving).
   Preserve enough quota and scratch headroom for foreground traffic
   and the copy. Record the current generation, requested weight,
   and ordered destination ports. For the first append in this
   example, submit the command from the authority host as its user.

   ```sh
   env -u FORGE_CLUSTER_SPOOL_DIR -u FORGE_CLUSTER_DASHBOARD \
     forge-service grow-live "$ACTIONS" 1 2 19201,19202,19203
   ```

3. The authority checks for zero debt and freezes repair admission
   before installing the live write bridge. Earlier requests drain
   before the inventory walk. The bridge requires all three pinned
   acknowledgements on the current triple. A moving write must first
   reach all three pinned destination owners. Action publication requires
   three verified copies of each dependency, including the destination
   copies when the dependency moves. A moving key needs proof from both
   triples to report complete upload status or presence. Healthy traffic
   can keep using the same endpoint. A failed foreground request can
   leave the append running. Check the control result to learn the outcome.
4. On a confirmed abort before publication, verify the original
   generation is still active. Ordinary traffic continues on that
   placement under the steady two-ack rule. Resolve the failure and
   wait for healthy pins and zero debt again, then retry the same
   append without restarting the authority. Keep partial destination
   copies and reverify them on retry. If the control reply is lost,
   establish the settled generation before retrying. A sample showing
   the predecessor can arrive while publication is still in progress.
5. On success, record the new generation and the full ordered port
   list. Steady operation on the new map again requires three exact
   acknowledgements or two plus durable debt. Verify known CAS bytes
   and action results through the authority, and read known moved
   objects directly from all three assigned owners.

For a later strict recovery, reopen each committed owner on its original
port with its original volume, including the incoming group. Keep
`FORGE_LARGE_INVENTORY=1` and set `FORGE_REQUIRE_EXISTING_STORE=1` on
the owners. Reopen the authority on the same action volume, scratch
path and listener, passing every committed triple in publication order
and preserving the order within each triple. A
[supervised restart](LOCAL_CLUSTER.md#use-dedicated-large-owners) instead
loads the committed list from disk using the original launcher arguments.
For the successful append above, the explicit authority uses the following
command.

```sh
FORGE_CLUSTER_SPOOL_DIR="$SCRATCH" FORGE_MIRROR_ACKS=2 \
  FORGE_REQUIRE_EXISTING_STORE=1 forge-service cluster "$ACTIONS" 19000 \
  19101,19102,19103 19201,19202,19203
```

If authority loss made the publication outcome unknown, preserve both
port lists, all volumes and the original membership files. Follow the
[strict reopen procedure](LARGE_CLUSTER.md#recover-a-failed-or-interrupted-append)
with `FORGE_MIRROR_ACKS=2`. Check which generation and pins the
authority accepts before issuing a new append.

## Roll back to three acknowledgements

Restore all committed owners and pause client writes. Let in-flight writes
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
an empty queue. Stop one owner before dispatching a known upload above
16 MiB. Require an exact acknowledgement once the authority can classify
the closed port as a refusal before scratch replay for that peer. Check
`QueryWriteStatus` and one queued entry of that exact length in the
assigned group before and after a strict two-ack authority restart.
Confirm action publication fails while the dependency has only two
copies. Exercise a second owner failure with a new digest and require
the write to fail without creating a ticket for that digest.
Restore the original owners, verify drain and check exact data on all
three copies. Repeat with a configured pressure limit and check refusals
and recovery. Use the [strict Linux checks](VERIFICATION.md#large-object-authorities)
as controls. Run the [recovery and live append exercise](LARGE_RECOVERY_EXERCISE.md)
on private volumes and loopback processes. Include an interrupted copy,
same-authority retry and strict reopen of the published ordered placement.
