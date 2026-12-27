# 0040. Route disposable action records independently of payloads

## Decision

A fresh one-copy deployment can run multiple stateless edges against
separate, fixed sets of action and blob stores. Hash each action key to
one record store. Hash each output digest to one CAS owner. Use the
initial placement function for both. Neither choice depends on which
listeners happen to be reachable.

Each edge reads the same checksummed layout. It pins the assigned member
on every storage request. A record store also checks its durable layout
binding and slot before serving the record. The private response echoes
the layout, member, digest and size. Data and commit acknowledgements
carry a checksum over the address and exact stored encoding. Require one
complete response and terminal success. A lost acknowledgement is
ambiguous even if a subsequent lookup finds the committed value.

## Why split the two kinds of work

One local action database couples every metadata operation to a single
router. Independent local databases would miss each other's updates.
Forwarding all operations to one database would preserve the bottleneck.
Storing one action next to an arbitrary output would make its address
depend on bytes the reader does not have yet.

Here a record lookup releases its storage read lock before the edge
starts the potentially long CAS proof. The edge verifies the entire
closure before publishing a result and again on every lookup. A stalled
dependency cannot hold a shard lock across I/O. A previously fetched
record can still be served after a concurrent update if that fetched
version verifies. This is a cache, with no lease or cross-store transaction.

## Consequences

This introduces a private RPC per action operation. An action hit still
reads its dependencies. Traffic for a single hot action still reaches
one record shard. Multiple edges can share a placement without a shared
write counter, but throughput, fairness under skew and outage cost need
measurement. The single-router profile keeps its simpler local path.

The loss of a record store removes opportunities for hits even if all
the blobs survive. The loss of a blob store affects every action needing
one of its outputs. Degraded reads may miss. Updates cannot choose another
destination. No background replication, live reconfiguration or automatic
replacement exists for this profile. Keep the layout static and separate
from any replicated deployment.

See the [operator procedure](../DISPOSABLE_CACHE.md#independent-action-shards)
and [verification steps](../VERIFICATION.md#one-copy-action-shards).
