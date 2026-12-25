# 0015. Add a group on the running authority

## Decision

Add a single destination triple by appending to the existing weighted
placement history. The local authority owns the transition. Every RPC
takes one immutable routing snapshot. The old listener, action database
and bounded transport pools remain in place. A shared placement lock
held by a static edge excludes this operation.

## Why a prefill alone cannot work

A source inventory can return a page, then receive a write whose key
sorts before that page's cursor. The walk never sees the write. A
last-minute rescan still leaves a gap between its own last observation
and membership publication. A Linux regression reproduced a missing
acknowledged object with the copy worker alone.

A durable change log could close that gap but would add write traffic,
a retention boundary and catch-up backpressure. This first implementation
chooses synchronous writes on moving keys. It keeps the old triple
usable for rollback while bounding how much state the router must retain.
There is no second write to an unchanged group.

## Transfer and publication

1. Lock the existing placement exclusively, check the requested generation,
   compare the serving fingerprint with disk, validate the append and
   discover the new member identities. Reject duplicate owners, port
   collisions, active static edges and unsupported configurations.
2. Swap in a transition table. Newly admitted moving writes need all
   three destination acknowledgements before dispatch to the source.
   Batch updates retain request positions, including item-level failures.
   ByteStream shares one upload buffer and permit across both phases.
   A canceled RPC can still finish on old owners behind the inventory
   cursor. For moving keys, require both layouts in QueryWriteStatus and
   FindMissingBlobs so the old copy alone cannot confirm publication.
   Require old-only handlers to finish before reading the first page.
   A later attempt must also account for any remaining handlers from
   the previous transition.
3. Walk the sorted union of the three pinned inventories in 128-row
   pages. Ignore retained historical copies that no longer belong to
   the source. For each moving object obtain verified bytes, check
   destinations, write missing copies and verify them again. The copy
   worker uses a shared background transfer permit and one payload at
   a time. Pacing charges logical bytes, with a fixed per-object delay.
4. Verify newly published actions against both placements. An output
   ahead of the migration cursor can be copied on demand. Walk existing
   action keys in 32-row pages without holding an index snapshot during
   owner RPCs. Verify dependencies on all three assigned owners. During
   this one audit, a 4,096-slot table remembers successful checks by
   full digest and size. A collision repeats verification. This relies
   on dedicated non-evicting owners and a fixed target placement.
5. While the write bridge remains active, persist the current and proposed
   receipt pair with immediate durability. Sync a complete replacement
   membership, rename it and sync the action directory. Commit the new
   receipt and retire the prepare in one transaction. Update the local
   action pin and routing table before releasing the placement lock.
   Existing dual writers are safe because any published moving object
   already reached the destination. The old immutable copies remain.
6. A failed copy or failed action audit restores the old table. If
   durable publication is uncertain the authority stops. On restart,
   strict recovery finalizes only a matching prepared successor. If
   the old membership survived, retire the prepare before accepting
   old-only writes. Otherwise a delayed copy of the new membership
   could authorize a map that no longer covers all acknowledged writes.

## Costs and limits

Moving writes can require six owner acknowledgements within the normal
RPC budget. The copy worker can revisit already copied data on retry.
A test with two actions sharing two outputs made twelve verification
reads before bounded reuse and six per attempt afterward. This count
covers the final audit only. It cannot predict device amplification.

The initial protocol uses a single trusted local authority with three
required acknowledgements, no outstanding repair worker and dedicated
standard owners with inventory enabled. It does not handle online
shrink, automatic decommissioning, or authority failover. A service
with independent frontends must prevent stale write routing across
generations.

## Degraded writes and repair

The second profile keeps the operator's two-copy setting on the
authoritative group. A candidate group has no durable placement of its
own. Allowing a missing copy there could leave the only repair entry
pointing at the old group. Force three acknowledgements on the candidate
until publication. The audit also checks every assigned member.

A foreground operation can encounter a target timeout while the
background copy is finishing. Retrying only on the old group and merely
notifying the copy task could acknowledge a key already behind the
cursor. Each transition has one decision shared by all its handlers.
Only one of cancellation and publication can move it out of the copying
state. A failed target call may rely on the original quorum only if the
decision is cancellation. The coordinator must own publication before
persisting any change. A canceled transition must drain before another
attempt starts. A transient per-item rejection follows the same rule
without clearing invalid inputs or other item failures.

A slow replica must not hide an integrity error already returned by
another replica. Each parallel upload call expires at the same midpoint,
so the router can inspect every outcome before deciding to cancel.
Malformed replies and identity mismatches take precedence over capacity
errors. A capacity error alone still fails the committed write policy.
Presence and status checks have no remaining original write to reserve
time for, so they share the full lookup deadline.

Repair entries describe immutable digests. Keep them across the switch
and re-evaluate them on the new map. A worker subscribes to route changes
without retaining the RPC snapshot during drain. Replacing the route
cancels its scan. A blocking completion already in progress can outlive
this cancellation, so the worker must also match its generation against
the durable receipt under the same store write lock used for publication.
The check applies to normal and assisted retirement batches. A stale
worker leaves the entries for the new worker. Restart uses the persisted
map and queue. The pinned edge repair endpoint cannot change generations
in place and remains excluded.

## Scheduling the online copy

Holding an owner write lock during an unrelated upload can make inventory
report a busy store. Abandoning the entire walk at that point wasted
completed transfer work in two [persistent trials](../GROWTH_TRIALS.md).
Retry only the busy peer at the same cursor and within the page deadline.
Replaying other owners would multiply work and mix observations from
different attempts. A poisoned store, identity mismatch or malformed page
still fails the walk.

Keep only one moving object in flight. [Pacing](../LIVE_PACING.md)
charges the logical object even on a retry and overlaps at most two
independent destination writes. Parallelizing the walk itself would retain
additional source buffers and compete with live traffic. Under pressure,
preserve foreground capacity first and allow a bounded serial fallback
when the reserve prevents progress. The final audit uses the original
reserve. Failed copies leave immutable bytes that a retry can verify
and reuse. No copy worker can publish the map on its own.

See [operator procedure](../LIVE_GROWTH.md),
[regressions](../VERIFICATION.md#live-capacity-expansion) and the
[placement model](0008-weighted-growth.md).
