# Maintain, replace or add a storage owner

Use this drill on a trusted Linux loopback host with synthetic data. It uses
one local action authority and independently started standard, non-evicting
owners. Keep a ledger of acknowledged digests, sizes and expected bytes.
Keep the action volume, membership files and each owner’s volume-to-port
assignment. Before opening any existing store, verify the mount and fence
the old writer. [Volume checks](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store)

| Situation | Operation | What clients can do |
| --- | --- | --- |
| Original owner is stopped or its original volume is temporarily unavailable | Restore the same volume and strictly reopen the same pinned owner on its original port. | With the router still serving, verified reads can use a surviving copy. New writes to the affected group require all three acknowledgements in strict mode. Two-ack mode can accept eligible writes with both survivors and durable repair debt. |
| Original volume is permanently lost or unusable | Stop the authority and the affected triple. Rebuild from the two pinned survivors into an empty replacement directory. | The offline replacement has a service interruption. An independently running router can serve under its existing policy while deciding or preparing for that stop. |
| Healthy cluster needs more capacity | Append an independent triple with `grow-live`. | The router stays online. Moving writes must satisfy the destination triple first and then the current placement’s rules. A failed copy, busy owner or deadline can require retries. |

For the local authority, choose `FORGE_MIRROR_ACKS=2` before taking the
owner down if writes must continue. It is a serving-router setting on
an enrolled local layout. Changing it on an already running router
requires a restart. An identity mismatch, integrity error, capacity error,
second failed owner or failed debt commit can still prevent a degraded
acknowledgement. A readable object or action only needs a verified copy of
each required blob. Presence and upload-status checks can apply stricter
replica rules. [Local acknowledgement and repair rules](decisions/0009-rolling-restarts.md)

The shared catalog binds its acknowledgement policy at enrollment.
Continuing writes with one owner unavailable requires a catalog already
enrolled with two acknowledgements, a reachable pinned voter majority,
and an active placement. Use `quorum-status` with the enrolled policy
and follow [catalog repair](QUORUM.md#observe-and-recover-the-shared-repair-backlog)
or [catalog growth](QUORUM_GROWTH.md). The local `rebuild` command below
accepts a local action directory. For managed `local-cluster` owners,
use the [launcher recovery procedure](LOCAL_CLUSTER.md#recover-from-a-managed-owner-exit).
In strict mode an unexpected managed child exit stops the launcher. The
two-ack launcher can recover one missing owner after readiness, but cold
launcher startup requires every committed owner to answer. The launcher
expects the original managed paths and pins during automatic recovery.

## Establish a baseline

Build `forge-service` and `guest-load` using the first build command in
[the launcher guide](LOCAL_CLUSTER.md#start-and-verify). Use the debug
binaries from that build. Start from a shell without unrelated `FORGE_*`
settings. Choose unused loopback ports and separate terminals for each
serving process. In the setup terminal at the repository root:

```sh
service="$PWD/native/service/target/debug/forge-service"
load="$PWD/native/service/target/debug/examples/guest-load"
umask 077
LAB=$(mktemp -d /tmp/forge-owner-lifecycle.XXXXXXXX) || exit 1
mkdir "$LAB/actions" "$LAB/owner-1" "$LAB/owner-2" "$LAB/owner-3" || exit 1
printf 'LAB=%s\nservice=%s\nload=%s\n' "$LAB" "$service" "$load"
```

Set the printed paths in the process and operator terminals. Start each
owner separately and wait for readiness. Retain `FORGE_PREFILL_SOURCE=1`
on later starts so that live append and scrub can page the indexes.

```sh
FORGE_PREFILL_SOURCE=1 "$service" "$LAB/owner-1" 19101
FORGE_PREFILL_SOURCE=1 "$service" "$LAB/owner-2" 19102
FORGE_PREFILL_SOURCE=1 "$service" "$LAB/owner-3" 19103
```

Start the router after all three owners are ready. Set `ack=3` for the
strict control or `ack=2` for the continuity drill, and record that choice
for subsequent router restarts.

```sh
ack=2
FORGE_MIRROR_ACKS="$ack" "$service" cluster "$LAB/actions" 19092 19101,19102,19103
```

In the operator terminal, require a full group at generation 1 and an
empty repair queue. Seed eight deterministic 128 KiB blobs and verify
their exact bytes. Run `repair-status` as the router’s effective user in
its network namespace. Wait at least one second between status samples,
including when moving to the next command block. If the router reports
`repair status busy`, wait and retry the sample. Health checks establish
owner identity. Use the byte checks below to verify content.

```sh
"$service" inspect-cluster "$LAB/actions" &&
  "$service" cluster-health "$LAB/actions" &&
  "$service" repair-status "$LAB/actions" &&
  "$load" seed 19092 0 8 &&
  "$load" verify 19092 0 8
```

## Stop and return the original owner

Stop owner 3 and wait for its process to exit. Leave the independently
started router and both other owners serving. For a planned volume
detachment, follow the volume procedure before disconnecting storage.
In the disposable drill, leaving the process stopped exercises unavailable
storage without moving any files.

```sh
"$service" cluster-health "$LAB/actions"
"$load" verify 19092 0 8
"$load" seed 19092 8 8
sleep 1
"$service" repair-status "$LAB/actions"
```

Health should exit 1 with a report showing `one_unavailable` for group 0.
The first eight blobs should still verify. The new seed should refuse in
strict mode. With two acknowledgements and both healthy survivors, require
the whole seed to succeed and a sample of eight pending entries in this
otherwise idle fixture. A failed upload can leave bytes on some owners.
Count a seed range as acknowledged only after its successful write check.

For two acknowledgements, also run `"$load" verify 19092 8 8` before
bringing back the owner. Verify its original mount and reopen it on the
recorded port.

```sh
FORGE_PREFILL_SOURCE=1 FORGE_REQUIRE_EXISTING_STORE=1 \
  "$service" "$LAB/owner-3" 19103
```

In the two-ack run, wait for the repair count to reach zero without
resending the seed. If progress stalls, check
space, owner identity and foreground pressure before proceeding. In the
strict run, wait for health to return `full`, then retry the immutable
seed with the same IDs. In either case, require unchanged generation and
exact bytes on the recovered owner and through the router:

```sh
"$service" cluster-health "$LAB/actions" &&
  "$service" repair-status "$LAB/actions" &&
  "$load" verify 19103 0 16 &&
  "$load" verify 19092 0 16
```

A different store at port 19103 cannot satisfy the old pin. A blank or
incomplete volume must fail strict reopen. Preserve an original volume
that cannot yet be mounted and leave the slot offline until recovery or
replacement is approved. Stop before taking another owner down if a
readback fails or debt has yet to drain. [Repeated restart checks](VERIFICATION.md#rolling-owner-restarts)

## Replace one lost store

Use the same one-group fixture after the preceding checks. Simulate loss
by keeping owner 3’s original directory offline. Preserve it as evidence.
On an actual incident, confirm the intended survivor volumes and that the
action volume is intact. Pause clients. Stop and reap the router, any
attached edges, manual repair or growth workers, and all three processes
in the affected group. The rebuild needs exclusive access to placement,
actions and the two survivor stores.

Use a fresh empty private destination on the intended volume with room
for the rebuilt data and index. Preserve the store limits used during
provisioning. In this fixture the original limits are the defaults.

```sh
mkdir -m 700 "$LAB/replacement-3" &&
  "$service" rebuild "$LAB/actions" 19103 \
    "$LAB/owner-1" "$LAB/owner-2" "$LAB/replacement-3"
```

Require success and `generation=2 rebuilt=16` for the clean fixture with
exactly those sixteen objects. Rebuild copies the verified union of the
two survivors and checks affected action dependencies. It replaces the
identity of one slot. The port order, weights and bucket assignments stay
the same. An object absent from both survivors needs another trusted
source.

If a command errors after it may have published, preserve the staging
files, replacement and survivors. Inspect committed membership and follow
the [action receipt recovery procedure](MEMBERSHIP_RECOVERY.md#action-database-receipt)
before retrying. A failure can leave a partial destination. Keep that
directory separate from any new attempt. A replacement slot requires the
new pinned store after publication. Keep the retired store offline and
preserve the action directory. Leave the original membership files in
place and reserve `enroll` for a known legacy port-only layout. [Stopped replacement checks](VERIFICATION.md#replacing-a-mirror)

Reopen the survivors with the preceding strict owner command on their
original directories and ports. Use the replacement at 19103:

```sh
FORGE_PREFILL_SOURCE=1 FORGE_REQUIRE_EXISTING_STORE=1 \
  "$service" "$LAB/replacement-3" 19103
```

Before restarting the authority, run `"$load" verify 19103 0 16` directly
against the replacement. Restart the router with the recorded `ack`.
`cluster-current` strictly reopens the existing action directory and
loads its committed placement.

```sh
FORGE_MIRROR_ACKS="$ack" "$service" cluster-current "$LAB/actions" 19092
```

Require the expected generation and ordered endpoints, a full health
report and a drained repair queue. Verify known bytes and a new accepted
range before resuming normal traffic:

```sh
"$service" inspect-cluster "$LAB/actions" &&
  "$service" cluster-health "$LAB/actions" &&
  "$service" repair-status "$LAB/actions" &&
  "$load" verify 19092 0 16 &&
  "$load" seed 19092 16 8 &&
  "$load" verify 19101 0 24 &&
  "$load" verify 19102 0 24 &&
  "$load" verify 19103 0 24
```

Use the [Bazel replacement replay](BAZEL_REBUILD.md) to exercise retained
actions and exact outputs through this maintenance path.

## Add capacity without a router stop

Keep every enrolled owner and the router running. Use the
[live growth preflight](LIVE_GROWTH.md#before-starting) for readable
inventories, storage headroom and edge restrictions. In the disposable
fixture, create the new directories:

```sh
mkdir -m 700 "$LAB/owner-4" "$LAB/owner-5" "$LAB/owner-6"
```

Start each new owner separately and wait for readiness:

```sh
FORGE_PREFILL_SOURCE=1 "$service" "$LAB/owner-4" 19201
FORGE_PREFILL_SOURCE=1 "$service" "$LAB/owner-5" 19202
FORGE_PREFILL_SOURCE=1 "$service" "$LAB/owner-6" 19203
```

Run `"$service" inspect-cluster "$LAB/actions"` and set `GENERATION` to
the reported value. For an initially one-group fixture and weight 2:

```sh
"$service" grow-live "$LAB/actions" "${GENERATION:?set the inspected generation}" \
  2 19201,19202,19203
```

Require the generation to advance by one and the new group to appear in
the committed order. Verify known bytes through the same router port.
Use the independent placement check below on each new owner. The
arguments after the count are the new zero-based group and the append
weight. The audit verifies moved bytes and requires a miss for the
objects still assigned to group 0.

```sh
COUNT=16 # Set 24 if you also seeded IDs 16 through 23 after replacement.
"$load" verify 19092 0 "$COUNT" &&
  "$load" audit-append 19201 0 "$COUNT" 1 2 &&
  "$load" audit-append 19202 0 "$COUNT" 1 2 &&
  "$load" audit-append 19203 0 "$COUNT" 1 2
```

An append moves ownership for some digests while retaining all original
slots. Old copies may remain on disk. Keep the original owners running and
use the [separate reclaim procedure](RECLAIM.md) when needed. A failed
append requires checking the committed generation before a retry. After
any lifecycle path, [scrub](SCRUB.md) can check indexed replica bytes
independently of health and repair counts. This drill exercises process
and storage lifecycle on one host. Independent host loss and power-loss
durability remain separate [production gates](PRODUCTION.md).
