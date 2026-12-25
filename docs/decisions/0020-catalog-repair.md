# Decision 0020. A shared repair queue for two-copy admission

## Context

With a [shared catalog](0018-shared-catalog.md), two independent routers
can write the same object. A local queue can disappear with the admitting
router. A separate queue write can leave a visible receipt without a
repair obligation, or an obligation for unpublished data. Replaying a
completion after a second publication could also erase new work.

## Decision

Keep three owner acknowledgements as the default. Enroll two-copy
operation on a new catalog only. The bootstrap format and its fingerprint
bind this policy on every router and operator command. An older strict
binary cannot silently open a two-copy namespace. Owners still run the
normal storage service. Changing policy in place is unsupported.

A router can omit one transiently unavailable member of a three-owner
group. It still needs acknowledgements from two distinct pinned members
and a writable catalog majority. A failed integrity check, identity
mismatch, insufficient capacity or second unavailable replica prevents
this acknowledgement. The implicit empty object has no stored payload.

For each nonempty degraded object a conditional transaction publishes
the immutable receipt if absent, writes a ticket keyed by digest and
size, and updates usage and the outstanding count. It compares the
configuration value and revision, accounting revision, and the observed
rows it changes. A page holds at most 30 distinct degraded objects.
A larger RPC may commit a prefix. Only a definite compare failure is
eligible for replanning. A lost reply leaves an uncertain outcome.
Clients can query completion or repeat an immutable upload.

The 4,096-ticket limit bounds outstanding work. Repeated admission
renews the same ticket at a new revision without charging twice. When
the queue is full, the router refuses work requiring a new ticket.
Already stored bytes may remain on owners without a receipt. Include
them in physical capacity estimates. Action updates verify published
dependencies and record missing copies before the conditional action
write. An action write can fail after an independent repair ticket has
committed.

## Recovery and expansion

Every two-copy router can process tickets in bounded pages. It holds no
exclusive claim across owner I/O. A stalled group can defer work while
another group makes progress. Background transfers leave capacity for
foreground traffic. On transient metadata pressure, a worker backs off
and retries from its current position. Insertions before that position
are picked up on the next sweep. A new router can start from page one.

The worker verifies a complete source and checks the other replicas.
It fills definite misses and verifies replacements. A failed check
leaves the ticket outstanding. Retirement compares the placement, queue
counter and exact ticket revisions, then deletes matching tickets and
decrements the counter in one transaction. Only confirmed deletions earn
completion credit. Two workers may still check or transfer the same bytes.
A lost acknowledgement may undercount completions. Use the committed counter
for backlog because process-local observations can overlap.

[Online expansion](0019-online-catalog-growth.md) prepares only when the
shared queue is empty. The prepare and first enqueue transactions compare
each other's state. A pending route requires full replication, including
both triples for a moving write. This prevents activation from stranding
debt under an obsolete assignment. This decision originally required
operator abort when an outage blocked a prepared append. The narrow
two-copy foreground exception is recorded in
[Decision 0022](0022-catalog-foreground-abort.md). Activation or abort
restores the enrolled policy.

## Evidence and limits

The [paired guest drill](../../test/guest/quorum-growth/vm/OUTAGE.md)
stops one owner and one voter after a completed append, replaces both
routers, restores the owner first and verifies cold recovery. It pauses
client requests while both routers are stopped. A single physical host
does not establish independent failure domains. Measure amplification
and recovery fairness at higher router counts before relying on this
policy at scale. The shared catalog retains its existing size limits.
