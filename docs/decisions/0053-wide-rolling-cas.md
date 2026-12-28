# 0053. Limit historical lookups when rolling past eight stores

A rolling root keeps its immutable layout, 2–8 control roots, fixed action
shards and one CAS write destination per digest. Keep the
[previous placement](0052-repeated-growth.md) through eight stores.
Accept 1–8 additions per step, up to 1,024 CAS slots. This is an algorithm
and record bound. A deployment still needs reachable ports, file descriptors,
memory and tested service budgets on every edge.

## Placement and cost

Replay the published widths through eight as before. At the first larger
width, gather the 65,536 bucket numbers in ascending order per writer.
The bucket is the first two digest bytes interpreted little-endian.
For each published expansion from M to N above eight, assign each slot
floor(65,536/N) buckets plus one to each of the first 65,536 mod N slots.
These quotas never grow for an existing slot. Visit donors 0 through M−1
in order and move just their excess to new slots in order, filling each
before starting the next. Balancing counts does not balance object sizes
or popularity.

For donor i of current length L, apply the SplitMix64 permutation in
[wide.rs](../../native/service/src/frontend/cluster/disposable/growth/paths/wide.rs)
to (N << 32) | (i << 16) | (L−1). Take the result modulo L. Replace the
selected element with the last and append the removed bucket to the
recipient. Keep vector order between steps. Never insert an intermediate
width. Reopen uses this same rule.

Keep two u16 slot IDs per bucket (256 KiB per map, 65535 means absent).
Only a moved bucket changes its writer and previous writer. Prepared
reads try donor then candidate. Activation reverses the order. Unmoved
buckets retain the most recent distinct published writer if any.
A replacement changes the slot identity across both choices. Looking up
every historical home would let misses cost hundreds of probes. Using
only the current home would discard every moved hit. The chosen limit
can discard a hit at prepare, including on the first wide transition.

Replay visits at most 523,776 donor positions after the legacy prefix.
Each slot vector reserves at most ceil(65,536/(slot+1)) u16 entries when
created and never needs to grow. Their sum is below 524,288 entries,
under 1 MiB of bucket scratch, plus vector headers, the prior legacy map
and output. Request snapshots can retain an earlier map. Peers and idle
connection bookkeeping scale with roster width. Unchanged peers are
reused across adoption and share admission limits. A capacity observation
runs at most eight probes concurrently with a shared two-second deadline.
Unobserved slots make strict readiness fail.

After accepting the exact prepared-to-active append, the watcher copies
the prepared wide pairs and reverses those whose fallback is in the
appended suffix. This preserves older sources for unmoved buckets and
leaves retained prepared views intact. The active map has a new identity
for proof rechecks. The watcher still replays on prepare, replacement and
cold open. Lookup uses the same pair directly in either phase.

## Failure and recovery

The first prepare past eight writes a v3 head with the ordered pinned
roster, served widths, operation, predecessor and phase under the existing
checksum and atomic replacement protocol. The maximum head and temporary
record size is 80 KiB. Legacy encodings and activation receipts stay
within 2 KiB. The head digest binds the full plan independent of phase.
There is no separate routing index to recover or trust. Follow the
[upgrade and recovery procedure](../OWNER_ROTATION.md#add-capacity).

An action proof rechecks the entire prior eligible set for each dependency
and descriptor against a single final local view. Losing even an unused
alternative can conservatively cost a hit or reject publication. This
avoids keeping a second proof ledger. After an owner write succeeds, a
wide edge checks that the destination pin is still eligible before
acknowledgement. QueryWriteStatus rechecks all prior eligible sources after
full verification. Lost eligibility returns unavailable, even if bytes
were committed. No write is replayed.
These cuts precede remote action commit or response delivery.
Later adoption or owner loss can still prevent a download. Already verified
read data and optional RAM leases retain their existing lifetimes.
