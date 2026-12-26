# 0025. Recover old copies separately from catalog retention

## Decision

After a committed append, offer a bounded scan of a stopped standard
owner under its store lock. Require both other source members to
answer with the right pins. Only consider a move to a later group in
the active placement. Require a published receipt, no outstanding
repair for the key and a direct verified read from each assigned owner.
Recheck the route revision before local changes. Refuse prepared
growth and reconstruction.

Commit each removal independently. An interrupted batch may already
have removed a prefix. Retry from its input cursor after checking the
placement. A fresh source audit reconstructs the remaining references.
Keep a single audited index through each nonempty batch and recheck
the extent layout before trimming. Release the lock before reporting.

An eligible dedicated CAS owner can opt into using one audited
interior gap when appending would exceed its segment limit. Restrict
the overwrite to wholly free 4 KiB blocks. Bound each gap write to
64 missing chunks and 4 MiB. Preserve the existing payload sync before
manifest commit and the reader exclusion check. Rebuild the ownership
map from durable manifests on startup. Refuse local action updates
and an unpublished tail.

## Why

Growth already transfers authority to the new group. It does not
free the previous disks. Removing a receipt would affect every router
and potentially every action referencing the object. Removing a
historical local manifest leaves both alone. A RAM hit cannot prove
the new owner holds the bytes.

Copying all survivors to compact the segment consumes extra space and
writes. Truncating only a free suffix costs less but can release
nothing. In the [installed rehearsal](../VERIFICATION.md#recover-space-after-team-growth)
two owners removed equal logical bytes. One segment did not shrink.
A subsequent repair placed 8,192 new bytes in that interior gap.

## Limits

The audit cost scales with the source volume. Stopping a member
reduces redundancy and can create new debt. The single gap can be
too small, busy or unusable for a large request. File length alone
does not establish available filesystem space. Neither operation
changes catalog quotas or provides ongoing eviction.
