# Use replaceable local disks for cache owners

Treat instance-store and other ephemeral disks as disposable cache space.
Provision each owner with its own filesystem and store directory. The
supported recovery paths below are for trusted Linux loopback deployments.
Process and volume-loss rehearsals use synthetic data. A real host loss,
provider lifecycle and recovery across hosts need separate qualification.
Reboot may leave a device's contents intact, but replacing an instance can
replace its device. Do not treat reboot survival as a persistence guarantee.

## Keep the catalog off disposable disks

Keep the original quorum bootstrap, all three independent etcd data
directories and recovery records on persistent storage outside the owner
disks. A reachable majority of the original voters is required for catalog
progress. Preserve the owner port, volume identity and active pin for each
slot. Two local disks in one machine share a host failure domain. A local
action authority instead needs its action store, placement, membership and
repair obligations preserved together. [Shared and local authority choices](QUORUM.md#choose-one-authority)

The installed team kit keeps its owners and voters under one state root.
Use a persistent volume for that root and follow the kit's
[mount interlock](TEAM_CACHE.md#require-an-installed-data-mount).
The interlock checks a single enrolled filesystem and refuses nested mounts.
For separately mounted disposable payload disks, keep voter and bootstrap
paths on persistent storage and use independently managed owner paths. See
the [standard direct quorum setup](QUORUM.md#start-a-disposable-cluster),
the [large direct setup](LARGE_TEAM.md#start-a-fresh-roster), and the
[volume qualification plan](decisions/0030-replaceable-data-volumes.md#qualification-boundary).
The installed kit does not split owner disks from voter data. Its optional
`volume-check SLOT` preflight checks one owner inside the shared root. It
does not make an instance-store root durable or add recovery from losing
that root.

The [five-disk rehearsal](../test/guest/disposable-owner/README.md)
uses independent owner paths. It withdraws a guest filesystem, accepts a
large output on the two survivors, then verifies a new build during
replacement. The test uses a persistent catalog and a preprovisioned spare.
It does not exercise a cloud provider's lifecycle.

## Check the mount before every reopen

Fence the previous writer and confirm it has exited. In the service's
mount namespace, inspect the recorded mount point and the filesystem
that contains the store. Use the actual absolute paths:

```sh
findmnt --mountpoint "$VOLUME_MOUNT" -o TARGET,SOURCE,FSTYPE,FSROOT,OPTIONS
findmnt --target "$OWNER_DIR" -o TARGET,SOURCE,FSTYPE,FSROOT,OPTIONS
```

Require the intended writable filesystem and mounted subtree. A lookup
by store path alone can report the root filesystem when the intended
mount is missing. Stop on a missing, unexpected, or read-only mount,
an empty path, or an incomplete store. A normal fresh owner launch can
initialize a blank directory and start writing to the underlying root
filesystem. Keep automatic creation out of restart scripts. Keep both
native store files together. [Mount and file checks](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store)

Reopen the original volume at its original port with its recorded
profile and other serving settings. For a directly managed standard owner,
the strict-open command is:

```sh
FORGE_REQUIRE_EXISTING_STORE=1 "$FORGE" "$OWNER_DIR" "$PORT"
```

Use the matching dedicated large flags on a
[large owner reopen](LARGE_OBJECTS.md#recover-a-stopped-owner).
Strict open checks existing store state and identity. Confirm the actual
mount independently, then verify the active pin and known bytes.

For the installed team kit, use its slot-specific
[pre-reopen check](TEAM_CACHE.md#check-an-installed-owner-before-reopen).
It requires the enrolled mount interlock and checks local files and the
profile header. It does not verify the catalog's active pin or placement,
the full configuration checksum, or payload bytes. Follow it with the
normal strict team start and status checks.

## Decide whether to reopen or replace

| Situation | Action |
| --- | --- |
| Original volume returns, intact and still selected | Reopen with the same pin and port. Keep a matching router serving to resume outstanding repairs. |
| Original volume is permanently lost | Keep the old writer and disk fenced. Provision a separate empty store with a fresh pin. Use the exact replacement procedure for the enrolled profile. |
| Selected replacement loses its process or is temporarily unavailable | Strictly reopen that same candidate with its new pin and port. Resume the recorded rebuild after confirming its worker revision. |
| A second owner in the affected group is lost, or the original voter majority cannot be reached | Stop replacement. Restore the original voters or surviving data. For a separate recovery point, follow the [stopped team restore procedure](TEAM_RESTORE.md#restore-without-overwriting). |

A single-owner cache has no other copy to serve: losing the only volume
makes its cached outputs unavailable until a deliberate new cache is
populated. In a shared catalog, reads need a verified copy of each required
blob and access to the catalog. A receipt alone cannot serve bytes. New
writes in a three-ack layout need all three acknowledgements. An already
enrolled two-ack layout can accept eligible degraded CAS writes on active
placement when both pinned survivors acknowledge and the catalog commits
repair debt. A second unavailable owner blocks two-ack writes. A read can
still succeed if the remaining copy verifies. Losing the only verified
copy leaves the output unavailable. Action publication has its own proof rules for
[large outputs](LARGE_TEAM.md#opt-in-to-action-publication-with-one-owner-unavailable).

Continued serving, a miss and repair are separate outcomes. With the
catalog majority reachable, a request can continue if a required surviving
copy verifies. If no copy verifies, the output is unavailable even when a
repair ticket exists. Repair needs a verified source and retires its ticket
only after the destination copy is checked. A cold reopen means opening the
same catalog and original store files with strict store checks, then
verifying known bytes and pinned identities. A replacement pin is a different
owner and must follow the enrolled replacement flow.

For an enrolled shared two-ack layout, capture the reports and exit
statuses with the original bootstrap and a clean operator environment.
Use the absolute service binary as `FORGE`:

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 "$FORGE" quorum-status "$CONFIG"
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 "$FORGE" quorum-health "$CONFIG"
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 "$FORGE" quorum-capacity "$CONFIG"
```

Verify generation, placement revision, pins and free space. Health and
capacity can return a partial report with a nonzero exit. For one
permanently lost owner, run
`quorum-replace CONFIG GENERATION PORT OLD_PIN NEW_PIN` only with the two
survivors, original voter majority and an eligible active placement.
Follow the [standard provisioning and replacement procedure](QUORUM_REPLACE.md#provision-and-start-the-new-owner)
or [large procedure](QUORUM_REPLACE.md#replace-a-large-owner), including
private coordinator scratch for large rebuilds. The selection advances
generation and installs the new pin immediately. Keep the retired disk
offline if it returns. After an interruption, consult status before using
`quorum-rebuild CONFIG GENERATION PORT NEW_PIN WORKER_REVISION` with the
post-selection generation and exact worker revision.
[Resume an interrupted rebuild](QUORUM_REPLACE.md#resume-an-interrupted-rebuild)

Rebuild completion and repair drain are separate checks. Require the
expected active placement, check the outstanding tickets, and verify
known acknowledged outputs through the router and assigned copies
directly. Keep failed or interrupted requests in the incident evidence.
For a stopped local authority, use the
[offline mirror replacement drill](OWNER_LIFECYCLE.md#replace-one-lost-store).

## Measure the cost of a replaceable disk

Compare matched workload windows at the same acknowledgement policy and
service level. Include owner loss, cold refills, rebuilding, failed builds
and retries in the accounting. Measure owner and voter space, device
writes, repair traffic and time to restore redundancy separately.
Receipt quota, allocated file bytes and actual device writes describe
different resources. Check free blocks and inodes as well as the
[owner and catalog quotas](QUORUM_CAPACITY.md#find-the-limiting-resource).
Report actual cache and worker spend per successful build when available.
Keep unmeasured charges unknown and compute-weighted hit coverage separate.
For frequent permanent loss, budget for the catalog-wide limit of 32
replacements and plan a separate migration before exhausting it.
No published performance measurement demonstrates a benefit from using
replaceable local owner disks. Treat this guide as an operating and recovery
path, not evidence of improved throughput or lower cost.
[Measure device writes](MEASURING_WRITES.md) · [Compare whole-window costs](CACHE_COST.md)
