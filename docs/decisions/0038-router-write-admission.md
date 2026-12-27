# 0038. Admit complete batch write sequences before dispatch

## Decision

On each shared-catalog router, allow at most three nonempty
`BatchUpdateBlobs` operations to advance from their first possible owner
write through catalog publication. Acquire a logical permit after the
bounded preflight and placement checks. Keep the existing four outbound
body permits and eight admitted unary requests. Every outbound request
still has to pay for its own body. A logical permit contains no data.
Empty or wholly invalid batches do not need a writer slot.

Give a batch update one monotonic cutoff for acquiring both kinds of
permit, one second from the start of admission. Never wait for a new
slot after that instant. A free slot can still be used immediately.
A queued request polled late must give its permit back before sending
anything. The cutoff includes time spent transferring earlier replicas.
It does not cancel work already dispatched or extend any transport,
movement, or publication deadline. Read batches keep the 25 ms cutoff.

## Group only work that is already waiting

When all three permits are busy, a fresh, valid, uncompressed singleton
of 1–4,096 bytes can join the queue for the initial standard catalog.
Require the same route, source triple, CONFIG revision and distinct
hashes. Leave ordinary writes, duplicates, a changed placement, large
storage, turnover and replacement on their existing paths. No gather
timer runs. A free permit bypasses grouping.

Each router holds at most eight waiting values. Compact oversized
protobuf allocations before retaining them. A permit holder can claim
up to eight compatible values and bill one bounded owner batch per
member. Preserve admission boundaries when an earlier request is
cancelled or a later grant runs first. At most 32 KiB of logical payload
waits in the queue and three more groups of that size can be in flight.
Transport copies, metadata and the existing request budgets are separate.

Recheck the exact revision before sending. Keep one read in progress
across individual deadlines. Drop each expired item as its cutoff passes.
Cancel the read and release the writer permit when the last deadline
passes. Recheck the time before dispatch. A router task retains the
permit through publication even when a caller disconnects.
Validate the HTTP status, a single supported gRPC content type, one
response and terminal success before accepting individual results. A
503 with an encoded success and an OK trailer is contradictory and
cannot count toward replication.

After the last owner reply, reserve an exclusive turn in the existing
local publication queue even if all three owners acknowledged the group.
Dispatching an independent healthy commit from each writer had allowed
three local writers to race for the same receipt counter. Keep owner I/O
outside that turn. A full queue of 16 waiters or a 250 ms wait expiry
refuses the group. Owners can already have data, but an expired group
cannot acquire a turn later. Other routers still contend for the counter.

Decide quotas in group order. Commit any degraded items with their
own tickets, receipts and counters in the same transaction. Require
ordered pins and a current CONFIG at publication. Retry only a definite
failed compare. An ambiguous response cannot justify an acknowledgement
or owner replay.

## Why

The shorter wait in [decision 0029](0029-batch-publication.md) worked
well on a memory filesystem. On a shared ext4 device, eight writers
could each acquire a body slot in turn and then fail to acquire the
next one. An acknowledged prefix on one owner alone cannot establish
a catalog hit. Simply increasing the timeout left many failures on
large batches. Keeping three sequences active leaves some transport
capacity available during common serial writes. Parallel waves can use
more than one permit, so this does not reserve a read slot.

The [disk trial](../BATCH_ADMISSION.md) also shows a cost. A fourth
active writer improved healthy singleton throughput in the short
comparison, but some item acknowledgements still failed during a
storage outage. Reducing the active set improved completion in this
sample. This is a conservative starting point for qualification.
A shared queue across hosts, more connections and blind retries would
increase coordination or work during overload.

## Failure and recovery

Cancellation before a claim sends no mutation. After dispatch, an
owner can have committed already. The body charge follows its existing
transport lifetime. Neither the new permit nor a timeout substitutes
for a durable acknowledgement. Keep placement revision checks,
per-request quotas, conditional publication and the existing repair
obligations. Inspect individual outcomes and reconcile uncertain
writes. No new state needs recovery after a router restart.
