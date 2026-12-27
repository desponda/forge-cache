# 0039. Reserve a complete download window for small disposable hits

## Decision

Offer a process-local, opt-in window on the
[one-copy router](../DISPOSABLE_CACHE.md#keep-outputs-for-immediate-download)
and standard fixed or live edges. Route the read back to the process
that served the hit. No state is shared between frontends. Large
layouts need separate byte and proof limits and reject this setting.
An action lookup already reads every dependency from its pinned owner.
Use the same verified stream for an immediate download. A new hit still
requires a fresh proof. A previous download, write, presence check or
warm buffer cannot establish one.

A flat row gives all direct edges. A directory row records its expanded
closure. Reserve slots and payload bytes for that set before retaining
any new buffers. Check the directory expansion and compare the complete
set while reading the owners. The proof path runs even after a failed
reservation. An absent owner produces a miss on lookup. A corrupt reply
must remain visible as an error.

Commit all verified buffers under one short lock before returning a
positive result. The lock covers only in-memory accounting. No owner
I/O runs while it is held. A cancelled or incomplete proof drops its
reservations. Concurrent proofs can reserve duplicates independently.
Only a successful publication can extend an existing window. Match
both SHA-256 and length. Never persist a payload or access time here.

## Bounds and alternatives

The five-second clock starts at publication. Readers that obtained
slices before expiry can finish later and keep the backing allocation
charged. Expired buffers are unavailable to new reads and can be pruned
by the next reservation or publication. Enforce 64 MiB and 256 allocated
entries across published, staged and still-referenced buffers. Each hit
is limited to 16 MiB and 32 distinct digests. Overflow means a lookup
miss after proof, with no partial extension. These are payload bounds.
They exclude protocol, allocator and table overhead.

A general recency cache can evict an output between lookup and download.
An owner lease alone cannot survive losing the only disk. Another
persistent copy would change the storage budget for every object.
This alternative spends bounded RAM only on verified action hits. It
can increase misses for larger actions, and retained bytes can outlive
a change in owner access. Keep the window disabled by default.

## Evidence and limits

The [loss trial](../VERIFICATION.md#download-after-a-hit) stops a real
owner between a successful action lookup and dispatch of a Bazel output
read. This does not cover router loss, long-deferred downloads, changes
of router or independent network and disk failures. Measure application
hit rate, avoided owner I/O and peak RSS under representative concurrency
before choosing the window for a workload.
