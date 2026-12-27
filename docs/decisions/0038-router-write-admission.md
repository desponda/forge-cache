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

Cancellation while waiting sends no mutation. After dispatch, an
owner can have committed already. The body charge follows its existing
transport lifetime. Neither the new permit nor a timeout substitutes
for a durable acknowledgement. Keep placement revision checks,
per-request quotas, conditional publication and the existing repair
obligations. Inspect individual outcomes and reconcile uncertain
writes. No new state needs recovery after a router restart.
