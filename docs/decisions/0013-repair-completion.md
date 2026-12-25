# Retain one repair source and retire verified work together

Repair previously retained a second full payload while checking other owners. It also committed a separate index transaction for every repaired digest. Neither is required by the immutable store contract.

Keep the first healthy payload under one transfer permit. By default stream every subsequent copy and destination readback through full digest and length verification without retaining the payload. The authority can opt into [fresh local checks](0011-owner-verification.md#automatic-repair) for these steps. Check all assigned owners before writing to any missing owner. This removes one full-size buffer and transfer permit per active repair. Streaming mode still transfers all verified bytes. Keep one job active and use the foreground admission rule below.

The worker accumulates only successful digest and length pairs within the current page of at most 16 jobs. Retire those pairs in a single immediate transaction. Reject contradictory lengths and abort the entire transaction on any invalid row. Keep failed or skipped jobs in the ledger. Increment completion counters only after commit. Concurrent submissions for the same immutable digest cannot invalidate copies already verified under the current placement.

Foreground degraded acknowledgements still require their own durable records. If interrupted before completion commits, the worker can verify already repaired copies again. After an uncertain commit, reopen the database before further work. Recovery must see either the old set or the whole committed removal. A slow item can delay retiring other items in the same page, including freeing capacity near the backlog limit. Carrying a batch across pages would increase that delay.

See [two-edge restart measurements](../REJOIN_LOAD.md#local-comparison). Neither logical index bytes nor sync requests measure physical device writes.

## Schedule retries independently

A transient failure used to pause the whole worker for 100 ms. Keep the
same minimum spacing for that group and allow others to use the interval.
Remember up to eight monotonic deadlines in memory. Save the page cursor
before rotation, then stably order the rotated page by remaining wait.
A group with zero wait is eligible first. Stability preserves rotation
within every group. A transient failure still skips the rest of that
group on the current page. If all groups are waiting, wait for the next
one in order rather than scanning past the page. This avoids repeatedly
skipping a healthy digest behind a failing one.

A process restart forgets these delays. Only committed removals change the
durable queue. One worker still holds one verified payload and processes
one job at a time. Per-group parallel workers would increase the transfer
and memory requirements. See the [paired measurements](../REJOIN_ISOLATION.md).

## Foreground transfer admission

Originally the worker needed two buffers and checked for three free
transfers before attempting a repair. After verification switched to
streaming, two long uploads could still exclude a one-buffer repair from
a four-slot router. A separate capacity check also left a race in which
the worker could enter the foreground queue.

Try to acquire two permits together without waiting. Immediately return
one and attach the other to the payload through verification, writes and
readback. This preserves one spare at admission without increasing the
pool or reserving capacity permanently. New foreground calls can take
the spare. The worker cannot guarantee progress under three or four
continuously active transfers. Count paced jobs deferred at this gate
separately from attempted repairs that failed. Keep the queue cursor
moving and retry deferred items on later sweeps. Explicit maintenance
keeps its existing foreground admission.
