# Read routing across live appends

## Decision

Keep a single authority for mutation. An optional `cluster-live-edge`
on the same Linux host routes immutable BatchReadBlobs and ByteStream
reads to the pinned owners. All writes, presence and upload-status
probes, and action requests use the authority. The authority selects
a placement at dispatch and owns the drain, dual write, repair and
publication paths. Reuse its existing RPC and body limits. An established
client connection can stay on one edge through successive appends.

## Why split the traffic

A static edge routes writes itself. Releasing its long-lived shared
lock after dispatch can let a delayed write land on the old owners
after the copy cursor passed it. A killed process cannot prove that
a dispatched upload stopped at the owner. Keeping the lock for its
lifetime prevents online expansion. Sending all calls through the
authority would also concentrate payload reads and lose existing
read service on authority failure.

## Handoff

1. Match the exact local authority and policy before accepting a client.
   A per-generation action pin binds the enrolled membership. Forwarded
   calls use a second pin bound to the directory and base file identity,
   port, acknowledgement count and replacement epoch. Each append
   increments the generation and the length of the append list by one.
   A rebuild advances only the generation, invalidating old delegates.
2. On a direct read, briefly take shared admission on the directory
   while acquiring an independent shared placement lock. Keep the
   placement lock through owner selection and verified materialization.
   Retain open descriptors for the directory, base and membership so
   inode reuse cannot disguise a replacement. Reject path changes and
   in-place edits. At most 24 blocking lookups can run or wait per edge.
3. The publisher announces intent by taking exclusive directory admission.
   It waits up to a second for placement leases. During intent or exclusive
   publication, forward traffic to the same authority. A long reader
   or a static edge can cause a bounded refusal. Retry after it drains.
4. Atomic replacement of the membership file triggers validation under
   the shared lock. Only a verified append prefix with the original
   member identities can extend a running edge. Share old channels and
   transfer pools. One caller refreshes the map. Other callers wait up to two seconds
   for it and then recheck the lease. An offline replacement requires a new edge.
5. After the action database commits the placement receipt, publish a
   32-byte local confirmation in `members.serving` by rename under
   the exclusive placement lock. It binds both pins and the exact
   membership file identity. An idle edge can then skip multiple
   successful appends and resume verified reads without a live authority.
   A missing or damaged confirmation requires a live handshake. The
   confirmation is disposable. It never selects membership on startup,
   authorizes a write or resolves a pending database transaction.
   A host restart always requires an authority handshake.

## Costs and scope

Each request checks filesystem identity. Publication can shift all
traffic to one authority. Forwarded uploads pass through two bounded
transport stages. Delegates use the router RPC budget of 30 seconds.
The original inbound deadline still applies. A live edge cannot provide writes, action results
or presence confirmation during authority loss. It can serve previously
confirmed immutable reads under shared placement. The filesystem,
all processes and the database still share one failure domain.

[Verification](../VERIFICATION.md#live-capacity-expansion) exercises
an active and an idle edge over two appends, the same port reused by a
different authority, offline owner replacement, interrupted transfers
and restart. Measure lock contention, transient fallback, total bytes,
and verified p99 at equal offered load before widening deployment.
