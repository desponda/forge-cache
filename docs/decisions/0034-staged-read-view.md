# 0034. Serve the committed revision during staged admission

A 256 KiB read could wait behind unrelated chunk verification, a large
append and its sync. Even a repeated upload with no payload growth
held the backend write guard during resident verification. In a forced
pause test a previously committed object could not be read while that
guard was held.

Preserve one serialized final admission and publish a temporary
[read view](../OWNER_READ_CONCURRENCY.md) of the immediately preceding
commit. Close the view when the mutation returns. Readers that overlap
a mutation have a single consistent cut, including when an upload fails.
Pinned verification must read the identity from that cut as well.

A permanent second index would need atomic invalidation across every
write and restart. Dropping the exclusive lock around file writes would
complicate duplicate detection, space accounting and recovery from a
partially applied commit. Keeping all reads under the write guard was
simpler but missed scheduled arrivals in the [direct-owner trial](../READ_CONTENTION.md).

The tradeoff is one additional read transaction and segment lease per
staged writer. Active storage jobs can retain old database pages until
they finish. Small overlapping reads recheck bytes instead of using a
cached range proof. No format or configuration change is required.
Measure tail latency, skipped arrivals and device operations separately.
