# Add capacity while serving

Use this path for a trusted local cluster of standard, non-evicting
owners. The router keeps its gRPC listener and action database open
while adding one weighted group of three independent owners. Existing
connections can keep serving builds. The action authority is still a
single process. Losing that process interrupts service until restart.

## Before starting

- Use the same binary on the authority and owners. Keep the current
  acknowledgement policy and leave `FORGE_EDGE_REPAIR` unset. Send
  requests directly, through ordinary frontends, or through
  [live edges](EDGE.md#live-edges) with the same acknowledgement policy.
  A static `cluster-edge` holds a shared placement lock for its lifetime.
  Move its clients to live edges or the authority and drain it before
  growing. If a long read delays exclusive access, retry the command
  after checking the committed generation.
- Set `FORGE_PREFILL_SOURCE=1` on each standard owner at provisioning,
  including each new owner. It enables bounded pinned inventory reads.
  Older owners without this option need a rollout before the first
  expansion. Never enable retention or write directly to a group.
- Use three dedicated, initially empty target volumes and stable ports
  unused by the existing group, router and metrics listeners. Reuse
  those same volumes and identities when retrying an interrupted copy.
  Keep directory identities and mount bindings under operator control.
- Check [current availability](HEALTH.md), free space, repair status,
  and the [logical transfer estimate](ESTIMATE.md). Leave room for
  concurrent writes, segment and index overhead and temporary duplicate
  copies. Ensure the action volume also has metadata headroom.
- The base placement starts with 1, 2, 4 or 8 groups. Each append uses
  a weight of 1 through 256 and adds one group, up to eight total.
  Keep the full order and history. The weights alone do not define the
  bucket map.

## Run an append

Use the same local user and action directory as the serving authority.
Here `P1`, `P2` and `P3` are the three new listening owner ports. This
example uses weight 2. Set `GENERATION` to the current value reported
by inspection, never an inferred group count.

```sh
service=native/service/target/release/forge-service
"$service" inspect-cluster "$ACTION_DIR"
"$service" cluster-health "$ACTION_DIR"
"$service" plan-growth "$ACTION_DIR" 2
"$service" grow-live "$ACTION_DIR" "$GENERATION" 2 "$P1,$P2,$P3"
"$service" inspect-cluster "$ACTION_DIR"
"$service" cluster-health "$ACTION_DIR"
```

Allow one operation at a time. During migration, other maintenance
commands that take the placement lock can refuse. The router continues
to serve traffic on the old map. It writes moving keys to the destination
triple first, then to the existing owners. Stationary keys keep their
normal write path. In the default three-copy mode, a target outage
can fail moving writes until the copy aborts. Clients must check per-item
status and retry failed uploads.
During this window, a moving blob is missing for upload purposes if
either placement reports it missing. A successful write status query
requires exact completion under each placement's policy. This can
prompt an extra upload while existing bytes are still being copied.

Success reports the committed generation, source inventory rows scanned,
moving objects and logical bytes examined, missing replica writes and
action rows checked. Copy counters exclude foreground RPCs and on-demand
replication for action publication. They do not measure disk traffic.
Check the group order, generation and health, verify known objects and
actions, then [scrub](SCRUB.md) the new group. Old copies remain on disk.
[Reclaim](RECLAIM.md) is a separate offline operation.

## Expansion with two acknowledgements

With `FORGE_MIRROR_ACKS=2`, the current group can still omit one
unavailable member and record durable repair work before replying.
While copying, a moving write must reach **all three** new owners first.
If a foreground operation encounters a transient destination failure,
the router can cancel the append and finish the request on the old
placement alone. Confirm that the generation did not advance, restore
all owners and retry expansion. The copy itself requires readable
inventories on all participating owners.

Cancellation cannot win after the authority has reserved publication.
At that point a failed destination operation can require a client retry.
An identity mismatch, corrupted response or invalid request remains an
error. Slow destinations can consume part of the foreground deadline.
The router reserves the final half of the five-second CAS write budget
for the original group in this mode. A stalled original group can still
cause a timeout.

After publication, the same two-copy setting applies to the new group.
Check [repair status](REPAIR_STATUS.md) on the committed generation.
Allow old repair work to be rechecked against the new owners. The router
can restart with a pending queue. Keep the same acknowledgement policy
when restarting and verify that the queue drains once every owner returns.

## Restart without changing the command

For the first launch use the ordinary `cluster` command with the original
ports. Configure the supervisor's subsequent launches to use the command
below with the same authority port, volume and service settings.

```sh
service=native/service/target/release/forge-service
"$service" cluster-current "$ACTION_DIR" "$PORT"
```

This form always requires existing storage, a validated committed layout
and the corresponding receipt or exact pending transition. It does not
initialize or discover owners. The explicit `cluster` form remains
available and rejects a list that differs from committed membership.
Do not roll back only the membership file after publishing a change.

## Interruptions

| Event | Consequence and recovery |
| --- | --- |
| Busy placement, stale generation or invalid target | The old layout remains authoritative. Resolve the conflict and inspect before retrying. |
| Copy or dependency check fails | The old layout resumes ordinary writes. Repair the cause and retry. Already verified target objects can be reused after fresh checks. |
| Operator disconnects while copying | The authority cancels copying when it observes the disconnect. Near publication the result may be unknown. Inspect the committed generation before retrying. |
| Authority exits during preparation or publication | Keep all volumes. Follow [volume recovery](VOLUME_RECOVERY.md) and reopen with the committed layout. The new receipt can finalize only the prepared successor. An old-layout reopen retires any unfinished prepare before accepting writes. |
| A reply is lost after publication | A retry with the old generation is rejected. Check the current membership and known payloads before issuing any further change. |

A retry scans again from the beginning. The scan is bounded in memory,
but cost grows with inventory and active actions. This path does not
coordinate multiple independent authorities, remove nodes, or provide
uninterrupted service during an authority failure. See the
[protocol decision](decisions/0015-live-growth.md) and
[verification steps](VERIFICATION.md#live-capacity-expansion).
