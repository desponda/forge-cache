# 0054. Bound disposable action metadata independently of payloads

## Decision

A stream of distinct actions can fill an action shard while all of
them share one unchanged file. Allow a bound action shard to reclaim
encoded records on publication, with explicit per-shard limits. Keep
the original refusal policy by default. Preserve the index format.

The serving process remembers a queue of at most 65,536 digest and
size pairs. A hash table holds each encoded length and one reference
bit. Startup verifies each stored checksum, sums the lengths, checks
the usage row and reconstructs cold order by key. Startup work is
linear in live metadata, capped at 1 GiB of encoded results. Payload
files are never copied. A lower limit cannot implicitly retire data.

Set a bit on a verified record fetch. A shard cannot tell whether
the edge then found all its dependencies, so this is an approximate
reuse signal. Updating a persistent timestamp would put a write on
the hit path. A strict FIFO would discard a reused row as readily as
an unseen one. A duplicate publication does not set the bit.

## Admission and failure

Credit the old record when replacing a key. Look at the first 64
queue entries, preferring cold ones. If needed, consider referenced
entries from that same prefix. Never choose the incoming key. Remove
at most 16 victims. If the first plan would need more than 16, restart
selection from the same prefix in descending encoded length. Equal
lengths favor cold records, then earlier queue positions. Recheck each
length and checksum inside the write transaction. The insert,
removals, usage and any format marker commit
together with immediate durability. Only then rotate the surviving
examined entries, clear their bits and install the new length.

Insufficient space in that window can refuse admission even when
a larger search could succeed. Corrupt records remain errors.
An uncertain commit fences the shard until reopen. No caller needs
to reconstruct a queue after a failed commit in the same process.

A removed action is a miss on the next lookup. An edge already
holding a verified record can finish its closure check. This policy
does not affect live data in any CAS store. Count recomputation and
unused payload bytes separately in the [qualification run](../VERIFICATION.md#action-turnover-under-pressure).
