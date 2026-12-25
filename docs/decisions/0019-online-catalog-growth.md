# 0019. Change a shared placement without stopping the routers

The three-voter catalog can move a digest to a new owner group while
independent routers keep publishing blobs and actions. This extends
[decision 0018](0018-shared-catalog.md) for the strict three-copy profile.
See the [operator procedure](../QUORUM_GROWTH.md) and
[guest exercise](../../test/guest/quorum-growth/README.md).

## Placement and publication

Preserve the original bootstrap file and its fingerprint. The CONFIG row
binds the initial placement, the committed appends and at most one pending
append. A transition compares both CONFIG bytes and modification revision.
An abort increments a durable counter so even an identical new prepare
cannot recreate an earlier history. The row version must match the count
of prepare, finish and abort transitions. Require matching binaries before
the first prepare. A rollback to generation-one software cannot interpret
the changed record, even following an abort.

Routers share decoded placement views inside one process. A cached view
selects connection pools. Only a conditional catalog transaction can
publish metadata. Pages and individual mutations can observe different
committed revisions. Reads select the current generation. A moving write
must reach all three new owners first, then all three current owners before
publication. This preserves a readable current copy on abort and a complete
destination on activation. The canonical empty digest has no receipt.

A stopped router can miss several transitions. An owner acknowledgement
obtained under one placement cannot authorize publication under a different
placement. If the condition definitely lost, refresh the route and establish
the required copy proofs again before retrying. This includes action
dependencies and completed streams whose client buffers are already gone.
Release upload resources before acquiring a new transfer slot. If a catalog
reply is lost the result is unknown. Observe the committed state before any
new operator action. Replaying an action mutation could overwrite a winner.

## Complete a bounded scan

After prepare, take a consistent usage count and modification revision.
Walk the immutable receipt keys in strictly increasing order, at most 64
per transaction. Validate key, size, identity, creation revision, version
and payload binding. Count only receipts created through the usage barrier.
Require exactly the saved count. Each such moving object must pass target
verification or be copied from a verified source. A new receipt behind
the cursor is safe because preparation already required its destination
proof. The catalog caps the entire scan at 65,536 receipts.

This proof depends on permanent, immutable receipts and atomic usage
accounting. Eviction, receipt replacement or owner reassignment requires a
different protocol. A historical snapshot would need protection from log
compaction for the duration of a large copy. A fresh ordered scan needs
only one page and its cursor. Restarting the scan trades repeat verification
for a small recovery state.

## Interruption and cutover

One worker claims the prepared revision by comparing CONFIG and the prior
worker row. Each page and the activation transaction also check the claim.
A stopped worker's successor must present the last claim revision. Recheck
the claim within large or slow pages after pacing and before the next
transfer. This limits redundant work after cancellation. An in-flight
immutable copy can still finish. Stop the previous process before takeover
to preserve the aggregate bandwidth budget.

Recheck pinned owners before committing the next placement. Aborting an
exact prepare requires no working destination. Both outcomes advance
CONFIG, fencing old claims. No transition deletes source or abandoned
destination bytes. Old readers can finish and a failed operation can be
diagnosed, at the cost of temporarily retaining extra replicas. Schedule
capacity for both placements. A future reclamation protocol must account
for old readers and current action dependencies.

The strict profile can refuse moving writes when one required owner is
unavailable. A common catalog and online appends do not by themselves
provide degraded writes, client failover, or evidence of independent
physical failure domains.
