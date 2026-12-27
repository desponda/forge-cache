# Reading during a large upload

A [dedicated large owner](LARGE_OBJECTS.md) can keep serving committed
objects while it admits a staged ByteStream upload. An incoming object is
invisible through this path until admission completes. A client that needs
the new object must first wait for a successful write acknowledgement.

## Which requests can proceed?

| Request | Behavior during admission |
| --- | --- |
| ByteStream Read | Verify the requested object against the committed revision. This includes large objects and partial ranges. |
| QueryWriteStatus | Report only complete objects present at that revision. |
| BatchReadBlobs and FindMissingBlobs | Resolve the whole batch at one revision, retaining the normal batch and item limits. |
| Pinned content verification | Check the member identity and freshly authenticate the payload from that same revision. |
| Other operations | Keep the existing locking and admission rules. This includes local action RPCs, inventory and mutations. |

Regular and retaining owners have no large upload budget and keep their
usual paths. A small write, exhausted worker or a slow disk can still delay
or refuse a read. The [contention measurements](READ_CONTENTION.md) cover
direct ByteStream traffic.

## What holds a revision open?

The two staging slots bound concurrent prepared uploads. Only one writer
can publish a view. It holds the exclusive backend lock, captures a redb
read transaction and pins the segment prefix at that transaction's
committed end. It publishes the view before changing the store. The second
writer waits outside the reader gate. No payload work runs under that gate.

A read either takes a normal backend read guard or borrows the published
revision. It cannot wait on the staged writer between choosing these two
paths. The writer withdraws the view before releasing its backend lock,
including on failure or unwind. An overlapping reader can finish on the
old revision. A fresh request after the acknowledgement cannot acquire
it. Reads from a pinned revision bypass whole-object request coalescing
so that a later read cannot join a flight based on an earlier index.

The owner still limits blocking storage jobs to eight. ByteStream and
large verification also require a transfer permit. A slow large download
keeps a segment lease and its permit, with at most one chunk request
in flight. The database transaction ends after verification once its
last borrower leaves. Cancellation keeps blocking work charged until
it stops. A poisoned backend refuses new accesses.

## Why keep verifying bytes?

The old index describes which bytes are committed. It cannot tell whether
a disk returned those bytes intact. Reads still check object length,
ordered locations, committed extent bounds, individual chunk digests and
the whole object digest, even for a short requested range. Large reads
also check the chunk boundaries and verify extents again during streaming.
A presence query alone establishes no payload proof.

An earlier reader can survive the end of the write because published
extents stay immutable for its lease. Changing the reachability of those
extents requires exclusive offline ownership. A future allocator must
preserve this constraint. See the [design decision](decisions/0034-staged-read-view.md)
and [verification guide](VERIFICATION.md#committed-reads-during-admission).
