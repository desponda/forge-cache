# 0045. Keep large rebuildable outputs on one owner

## Decision

Use a separate, fixed, Linux layout for [large disposable
outputs](../DISPOSABLE_LARGE.md). A file has one CAS destination.
Its action record also has one destination, chosen independently. Use
this for rebuildable data when the operator accepts losing cached work
with a disk. The shared catalog still targets three copies.

## Boundaries

- Require every CAS owner to pass a large-profile identity check before
  writing the map. Bind the format and complete ordered roster to action
  stores. Validate the typed owner identity during use. Restarting an
  edge from a saved layout works while a store is offline.
- Keep the 3 MiB aggregate batch limit. Allow identity ByteStream up to
  128 MiB and at most 192 MiB of distinct dependencies per action,
  subject to tighter limits for logs, descriptors and action records.
  A hit proves the complete closure at lookup time.
- Reserve at most two scratch files and 256 MiB per edge. Hash the
  entire file before forwarding an upload or returning any range.
  Keep transfer and scratch reservations alive through outstanding I/O.
  Limit upload intake and replay to a single 25-second budget. Use a
  separate 25-second budget for proving an action's dependencies.
- Accept an upload only after the selected owner confirms its size.
  A clean opening miss or recognized opening disconnect can permit a
  rebuild. Reject failed HTTP exchanges, mismatched evidence and
  incomplete streams. Interrupted downloads can still fail a build.

## Trade-offs and evidence

Accepting writes on another owner during an outage would require a
durable placement decision or a later search. Keeping one destination
bounds both work and the number of copies. Streaming unverified data to
the client could reduce latency but would expose bytes before the final
digest and status were known. Staging a large transfer can add scratch
writes and rereads at both ends. Full action proofs can repeat reads
on a later download. Count device operations separately from durable
copies.

The [verification procedure](../VERIFICATION.md#one-copy-large-outputs)
separates a 128 MiB transport check from a seven-build Bazel experiment.
The latter exercised an owner stop and return with both edges running,
using original storage. It does not qualify permanent loss, mixed-load
tail latency, independent hosts or live changes to this layout.
