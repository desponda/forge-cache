# 0036. Split receipt accounting for a fresh standard catalog

## Decision

Use `quorum-init-striped` to opt into eight counters in the same etcd
cluster. This is a separate standard catalog format. The default
`quorum-init` remains unchanged. The catalog still has a hard limit
of 65,536 live receipts, 16,384 actions and 64 MiB of charged action
bytes. A two-ack setup still owes the third copy. It can have up to
4,096 outstanding tickets.

Two routers publishing different receipts used to compare and rewrite
the same usage row. A write in one group could invalidate a complete
attempt in another. Assign a receipt to the low three bits of the first
SHA-256 byte. A full acknowledgement inserts an absent receipt and
updates only its lane and any lanes lending capacity. The action usage
row no longer participates in that transaction. CONFIG value and
revision still fence placement in every write.

## Accounting and recovery

Create CONFIG, the action ledger, all eight counters and the optional
debt counter atomically. Each has the same creation revision. The
bootstrap magic distinguishes the two acknowledgement policies and
prevents a legacy binary from joining. Store action count and charged
bytes as two sealed big-endian unsigned 64-bit integers at the existing
usage key. The new keys `/forge/v1/slots/0` through `/forge/v1/slots/7`
hold the sealed pair of used and allowed receipts in the same encoding.
Bind each seal to its key.

Each lane starts with 8,192 credits. In a single linearizable cut, read
the current counters, usage, required keys and a CONFIG fence. Reject
missing counters, changed origins, malformed encodings, a limit sum
other than 65,536, or any used count greater than its limit. A receipt
must predate or equal its lane's last modification. A ticket renewal
touches its lane even when the counts stay fixed. Action records have
their own upper revision bound.

Charge each distinct missing receipt once. Satisfy all accepted callers
in FIFO order before finding spare capacity. A deficit borrows unused
credits from the largest remaining donor, breaking ties by lane number.
Compare every changed row by its exact modification revision, including
donors. Transfer limits and insert receipts in the same transaction.
Returned limits can move again. The sum is conserved even when
independent writers advance disjoint lanes. A stale compare triggers a
bounded replan. An ambiguous response never triggers a blind replay.

Where a two-ack write needs a ticket, create or renew it in the same
transaction. Queue accounting stays separate. The repair worker can
remove a verified ticket without changing receipt counts. Withdrawing
a marked receipt still requires an action dependency scan, an exact
receipt revision, absence of debt and the placement fence. Delete and
refund the corresponding lane atomically. Reusing the same digest after
withdrawal creates a new receipt revision. Neither a stale command nor a
stale transfer can stand in for that incarnation.

An append or rebuild scans receipts using the cut of the whole
snapshot. An action revision alone can predate every blob. Reconcile
each lane's count and upper revision as well as the aggregate. Verify
the same distribution during candidate planning at the historical cut.
A normal paginated inventory lists entries, and does not prove physical
presence at a storage owner.

## Bounds and tradeoffs

Limit a publication to 54 receipts or 26 receipt and ticket pairs per
transaction. With all eight lane rows involved, the largest healthy
page uses 64 compares, 62 writes and 64 conflict reads. A degraded
page uses at most 63 compares, 61 writes and 63 conflict reads.
Keep the existing 67-compare and 66-operation client limits. The
per-caller admission cap stays at 16 items for grouped calls.

Every striped snapshot includes eight extra exact-key reads, even a
point lookup. The fixed set adds no transaction round trip and detects
drift in otherwise unrelated counters. Selective reads would save
metadata bandwidth while losing this complete balance check. Per-router
reservations would need to recover credits from a failed router.
Fixed per-lane quotas could reject an insertion with free slots
elsewhere. Keep the complete cut and measure its cost.

This does not scale out etcd consensus. Two requests touching one
counter can still conflict. Wide batches commonly touch most lanes.
Actions and debt each retain a shared counter. The router may run out
of owner transfer slots before the catalog is saturated. Use the
[pressure trial](../VERIFICATION.md#striped-catalog-accounting) to
compare confirmed work at matched load.

In [24 queued-write trials](../STRIPED_PRESSURE.md), the mean write
wave fell 2.6% with all owners present and 9.3% with one down. The
cross-router read wave regressed in both conditions. All roles used
one guest device. Keep the default unchanged pending sustained tests
with independent storage and a near-full catalog.

## Operating boundary

Use fresh voters, fresh standard owners and a new bootstrap path in
an isolated trial. Follow the [CLI example](../CLI.md#spread-receipt-writes-across-eight-counters).
For two acknowledgements set `FORGE_MIRROR_ACKS=2` on the initializer,
routers and matching operator commands. Before serving, verify all eight
entries in `quorum-status` under `receipt_lanes`. Each reports its
lane number, used credits, limit and modification revision. Missing,
recreated or incompatible metadata requires investigation. Never
reinitialize or hand-edit an active catalog to clear an error.

There is no in-place migration or downgrade. Keep the original catalog,
bootstrap and owners intact for rollback. To return, drain trial clients
and point them back at the original deployment. Trial-only outputs may
miss. Do not mix formats or issue a large-owner bootstrap against this
catalog. Real multi-host qualification and device-backed tail latency
under sustained traffic remain open.
