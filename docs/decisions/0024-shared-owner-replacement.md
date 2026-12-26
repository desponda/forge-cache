# 0024. Rebuild a lost team volume at its original port

## Decision

For an active two-acknowledgement catalog, install one new member identity
in the existing slot, then reconstruct the missing contents. Keep the
original bootstrap, receipt keys, shard weights and bucket assignments.
The procedure requires a voter majority, both surviving pins in that group
and a distinct, prepared owner at the old address. Keep all other slots
unchanged. [Operators](../QUORUM_REPLACE.md) confirm the old and new pins
as well as the generation. Never infer replacement from an empty mount.

## Publication and recovery

A conditional CONFIG transaction advances the generation, records the
old pin, new pin and slot, and publishes the new pin in the current route
with a rebuild marker. This is the point of no return. A client may
already have committed with the new member. A second replacement, a
prepared append and action retirement must wait. A second permanent
loss during reconstruction is outside this procedure.

A writer can still publish with two durable acknowledgements and a
[repair ticket](0020-catalog-repair.md). New publication and ticket
changes require evidence for the selected members. Old tickets keep their
meaning because the bucket map is unchanged. Repair verifies the current
pins and compares the exact ticket and placement before removing debt.
A stalled writer can fail and a request can lose its response. Check
the authoritative state before retrying a mutation.

The worker claims the published revision, takes a linearizable receipt
cut and [scans the catalog](0019-online-catalog-growth.md) in bounded
pages. For that cut it checks every affected receipt on all three current
members. It copies from verified sources and checks the destination
directly. Later publications already use the new placement and can create
repair debt. A replacement worker must claim the observed worker revision
and start a fresh scan. No persisted count can stand in for this proof.
Completion compares both the claim and the installed placement, clears
the marker and preserves tickets. Check debt separately after completion.

## Compatibility and alternatives

An available original disk can simply reopen. Reusing its identity on a
blank disk would let a successful health check hide missing bytes. Moving
buckets to a fresh group would change assignments for unaffected owners
and still leave the damaged group in the route. Waiting for every repair
before replacement could strand tickets that require the lost disk.

The first selection switches the route from v1 to v2. All route readers
must understand v2 before that transaction, including any restarted
worker. Completing the scan keeps v2. The route retains at most 32
substitutions across the entire catalog, including the current rebuild.
The encoded extension uses two header bytes and 73 bytes per change, up to
2,338 bytes. Cold readers can verify the identity history back to bootstrap
and reject reuse. The [capacity report](../QUORUM_CAPACITY.md) exposes
remaining slots. There is no history reset or automatic downgrade.

## Evidence

The [real voter checks](../VERIFICATION.md#recover-a-lost-team-volume)
exercise a full candidate, stale claims, an interrupted copy, takeover
and strict reopen. They cover separate processes on one Linux host.
Record independent host and storage failures before relying on the
procedure across machines.
