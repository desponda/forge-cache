# 0018. Share publication metadata between routers

This decision applies to the isolated [quorum profile](../QUORUM.md).

## Problem

The local authority can persist placement changes and repair debt. Its
single action volume still determines where a client can publish an action.
Starting a second independent writer with a copy of that volume allows two
histories to diverge. Sharing a mounted volume would also tie the routers
to the same filesystem and locking guarantees.

## Decision

Keep immutable content on standard storage triples. Put the configuration,
live usage counters, digest and size receipts and encoded actions in a
dedicated three-voter etcd cluster. Use a small typed subset of the
[etcd v3 protocol](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto)
with the existing tonic and prost stack. Rely on the existing
[transaction and range API](https://etcd.io/docs/v3.6/learning/api/).
No voter or consensus algorithm runs in a Forge process. Preserve a
configuration file that pins the intended voter set, owner identities
and order. Every router reads one committed history.

A payload commit has two steps. First, put the bytes on every configured
replica. Second, publish an immutable receipt. If the second step fails,
copies can remain on individual stores without becoming visible. Routing
a read based only on a replica hit would leak those copies. Require the
receipt and validate the actual payload or presence according to the RPC.
The same rule protects action dependencies. Never manufacture a successful
response on a missing quorum.

Compare the exact configuration inside the mutation, along with its original
revision. A substituted endpoint can have the same numeric revision, and a
reply identity check would arrive after a write. Compare the usage revision
and absence or revision of every key being written. The usage update and
corresponding changes are atomic per page. On a definite conflict, re-read
and re-plan within a fixed attempt budget. A lost reply is a different case.
Do not retry a mutation on another member, especially a mutable action
replacement which a newer write could supersede.

During preflight, immutable receipts already present are safe to omit from
the subsequent publication work. Keep the owner uploads. The receipt does
not tell us whether a physical copy was lost. In the one-object retry test
the metadata cost fell from two lookups to one. The test removes and
restores a physical copy independently for batch and stream retries.

## Alternatives and boundaries

* Keeping bytes in the catalog couples large payloads and replicated log
  traffic. Store the small publication record there instead.
* Replicating only actions leaves the visibility of partially written CAS
  data undefined after a router crash.
* A local cache of positive metadata can avoid a read. With no invalidation
  or epoch protocol yet, every new RPC uses the pinned quorum.
* A two-owner acknowledgement needs durable replay and replacement fencing.
  Keep strict publication until repair debt can be atomically associated
  with the same placement and version as its receipt.

Keep this topology fixed until admission, concurrent copy and publication
can all use a common placement epoch. Two independent live changes cannot
safely borrow the local authority's in-memory writer gate. The unresolved
costs are a globally contended usage record, stale history, uncompacted
physical copies and payload verification on remote owners. The
[recovery evidence](../QUORUM.md#evidence-and-remaining-risks) is from
one physical host. It does not establish a production availability target.
