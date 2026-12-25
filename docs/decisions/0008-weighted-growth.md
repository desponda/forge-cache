# 0008. Append a weighted mirror group

The [original layout](0007-sharded-mirrors.md) can grow one triple at a time while stopped. Keep the initial 1, 2, 4 or 8 groups and append up to eight groups total. A weight of 2 allocates roughly twice the digest space of an original group. All three members of one group store the same logical objects. Weights cannot remove a bottleneck on one member or predict the popularity of a specific digest.

## Placement

Use the first two digest bytes as a little-endian index into a 65,536-byte table shared by router requests. The initial map takes the index modulo the original group count. All allowed initial counts divide 256, preserving every original assignment. The request path performs one lookup and retains no migration state. A fresh modulo calculation using the expanded group count would move keys among existing groups. Scoring every group per request would make routing work grow with the cluster.

Append a weight from 1 through 256. Allocate partitions by highest averages (D’Hondt). Compare weight divided by the next seat number using integer cross-products, breaking ties by earlier group. Start with proportional floors and award fewer than eight remaining seats. The new sequence of priorities can only displace old winners. Rank each existing group's partition IDs with SplitMix64 seeded by the new group count in the upper 32 bits and the ID in the lower bits. Keep the lowest ranks up to the new quota. Every released partition moves to the new group. A later append can move a partition again.

The original placement.v1 remains immutable. Until the first append, members.v1 retains its existing format. Afterwards it contains the v2 marker, generation, ordered added triples with weights, all identities and a checksum over the initial placement manifest, snapshot body and every reconstructed weight list and table. Startup replays the sequence and requires the exact expanded port list. Reordering, stale arguments, incompatible placement code or an older reader fail closed. Keep the complete directory together. The final list of weights alone is insufficient to reconstruct placement.

## Offline transfer

[Preview and grow](../VERIFICATION.md#weighted-growth) while preserving the original disks. Stop the router and owners before transfer. Take the placement lock and open the action store and every source with their exclusive store locks. Validate source identities in order. Create three fresh targets with distinct identities. Read 32 inventory entries per page from every source, including partial uploads. A historical copy is allowed only on a group to which the digest once belonged. Ignore obsolete copies and stationary partitions. Earlier sources in the same group identify duplicates without an in-memory key set. The job reads and verifies one source copy for each moving digest missing on any target. Corruption in that copy aborts the operation. This is not a full scrub of redundant or stationary data.

Group writes up to 128 items and 3 MiB. Larger objects up to 16 MiB use individual writes. Complete each batch on all three targets before continuing. Scan and verify each target's full payloads, object count and placement, then verify every action dependency assigned to it. Sync the target directories and parents before [publishing membership](0007-sharded-mirrors.md#member-identity-and-recovery). No caller sees a partially built group through the router. The first successful growth writes generation two after a fresh enrollment. Future replacements and additions advance it.

At most 25 stores are open, each with a 16 MiB index cache. At most eight placement tables plus one 128 KiB rank scratch array are needed for a replay. Memory also includes the current batch, a single additional blob, storage scratch, metadata and filesystem cache. Transfer time includes a full metadata scan and repeated action checks. Old copies continue to occupy space. A subsequent rebuild copies only current assignments. Reclaiming historical space in place, aggregate throttling, online cutover and networked membership remain open. The [production gates](../PRODUCTION.md) still require independent hosts and sustained measurements.

## Live prefill

Before stopping the router, [copy into three offline destinations](../VERIFICATION.md#live-prefill) with the existing assignment authoritative. The operation leaves the action store and membership untouched. Holding a shared placement lock excludes cutover and membership replacement for one invocation. It can delay router startup, which needs an exclusive lock. Existing traffic continues. Only standard owners explicitly started with FORGE_PREFILL_SOURCE=1 serve the new local migration RPC. The request must carry the expected identity. Any trusted local caller can discover that identity. Keep this capability disabled outside trusted maintenance.

Use stateless ascending pages with an exclusive SHA-256 cursor. One owner job at a time takes a nonblocking read lock, reads up to 128 CAS entries and releases the revision before network delivery. No actions or payloads are returned. Request and response messages are capped at 64 and 8192 bytes. Short snapshots avoid pinning obsolete revisions across a long transfer. Concurrent insertions behind the cursor can be missed.

The client visits the original members in order and requests one moving blob at a time via verified ByteStream. Require strictly increasing keys within each source. Use the existing batch limits. A prefill marker in each new directory binds the previous membership, proposed ports and weight and all three ordered destination identities. Resume only with identical inputs. Do not start the new owners until cutover. Failure during initial marker creation can require three fresh directories.

Each invocation caps work at the requested number of newly copied objects, 1024 metadata pages or the first object reaching 1 GiB of logical input, whichever comes first. The byte threshold can overrun by less than one 16 MiB blob. Pace logical input per process with at most one object of burst and no idle credit. Disk writes include three replicas and metadata. One process opens three destination caches of 16 MiB each plus the current object, a bounded batch and runtime overhead. Multiple processes multiply cost. Run only one at a time.

After flushing a bounded pass, checkpoint the member position and last digest in the first directory. The checksummed cursor is advisory. An interrupted pass may repeat work. A missing or torn cursor restarts the scan. Presence in all three target indexes can skip a download. Offline cutover always ignores the cursor, scans the source union, fills partial writes, verifies every target payload, checks each target digest against the source union, reconciles counts and logical sizes and checks action dependencies. A foreign or corrupt target prevents publication. A staged object can remain usable even if source media degrades after prefill. No automatic source scrub occurs.

## Defer a temporarily unavailable source

An optional prefill mode lets the remaining owners supply verified data during a rolling restart. Keep the old map authoritative. A timeout or UNAVAILABLE can defer one member per group per invocation. Explicit identity rejection, invalid inventory, missing data during a read, digest errors and local storage failures still abort. A second unavailable peer in that group on the same invocation also aborts. No acknowledgement policy changes. Unavailable members can contain unique partial writes. Always perform the full stopped reconciliation.

Flush the pending verified batch before continuing. A deferred page at the 1,024-page cap uses the maximum possible exclusive cursor to encode the end of this member. Resume at the start of the next member, including a possible all-zero first digest. Forget the cursor at the end of the last member. Rewinding a failed source at the cap could starve every later source. The checksummed cursor remains advisory. The per-invocation failure allowance resets when the next command starts.

Logical copy counts include only successful reads. One failed read per deferred source may add up to 16 MiB of partial network input before the next source and consumes a rate slot. Prefill never publishes membership, promises a complete snapshot or deletes old data.

### Replica preparation

Both live prefill and stopped growth already have the complete immutable input in memory. Compute its digest, CDC boundaries and chunk hashes once per input position, then borrow these results across the three sequential admissions. Keep ordinary single-store writes lazy. Parallel writers would also overlap syncs but would retain three transactions and repeat the CPU work.

The prepared list stores hashes and borrowed slices, never another payload copy. A 16 MiB singleton needs at most 1,024 descriptors given the 16 KiB minimum nonterminal chunk. For 128 objects totaling 3 MiB the bound is 192 full minimum chunks plus up to 128 tails. Vector capacity and allocator overhead are additional. Nothing is persisted for reuse on a later attempt.

Reject malformed input before touching any destination. Existing objects and reused chunks still require each local store's own checks. Each destination commits independently. On a capacity or storage failure, leave membership unchanged. Reopen after an uncertain commit. Resume a bound prefill stage against the contents of all three stores. Ordinary stopped growth requires fresh destination directories. The final scan and membership publication rules are unchanged.

## Reuse immutable metadata views during growth

A stopped source cannot change under the growth lock. Open one object
table per source and use it for earlier-member checks and final
destination membership checks. This uses at most 21 source views for
an append to eight groups. The alternative of retaining every moved
key would grow with object count. Presence alone never certifies bytes.
Verify each destination payload and match the entire source union
before publication.

During live prefill, open at most three destination views for a single
strictly increasing page of at most 128 keys. Drop the views before
waiting for payloads or writing. Earlier insertions cannot change a
different key in the same page. Reopen for each new page. Preserve the
order of copy failures and deferred page errors, and stop examining
rows at the byte or object limit. A first successful inventory page
with a nonempty exclusive cursor emits a resume diagnostic on stderr.
The existing stdout fields stay unchanged. The advisory checkpoint
never replaces the stopped reconciliation.

See [stopped index cost](../GROWTH_INDEX_COST.md) and the
[resume workload](../GROWTH_RESUME.md) for local measurements.
