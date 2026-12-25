# Bound large ByteStream transfers on one owner

## Decision

Use a separate opt-in index for [direct large owners](../LARGE_OBJECTS.md).
Keep the standard 16 MiB protocol envelope everywhere else. A client can
send up to 128 MiB via ByteStream on a dedicated owner. Batch limits stay
unchanged. A different index name keeps a standard process from silently
opening manifests that it cannot read. Mixing formats and attaching this
owner to a replica set fail before serving.

For an upload above 16 MiB, hold one of two scratch slots until its final
blocking task drops the file. Receive into anonymous storage on the owner
filesystem. Require exact framing and clean EOF before reopening read-only
and dropping the writable handle. Compute the whole digest and chunk plan
in a single pass outside the store writer lock. Inside the lock, recheck
the index, verify reused chunks and append only missing content in groups
of at most 64 chunks and 4 MiB. Sync the payload before committing the
index. An acknowledgement requires both operations to succeed.

## Failure behavior

An interrupted client retries from zero after checking committed status.
The kernel reclaims anonymous scratch after its last handle closes. An
interrupted append may leave a suffix. Fence further appends and verify the
committed prefix under exclusive open before truncating that suffix. Refuse
a damaged prefix. Preserve uncertain index failures for restart. Recovery
metadata scales with the number of distinct indexed chunks.

Range reads validate the entire object before sending data, then verify the
chunks used by the range. This costs first-byte latency even on short ranges.
Retention, reclamation and serving from mutable replica sets require their
own lifetime and recovery protocol before this envelope can apply to them.

## Alternatives and cost

Raising the buffered limit would multiply request and response memory by
the number of simultaneous RPCs. Streaming an unverified request straight
into the only append segment would serialize slow senders or require a new
scheme to retire abandoned extents. Staging costs up to 256 MiB of scratch
space per owner plus page cache. The [matched trials](../STREAMED_OWNER_COST.md)
saved one object length of process reads per staged upload by eliminating
a scan. At 128 MiB, median unique upload time fell from 1,450 to 1,198 ms.
The trials did not establish lower device writes. Require simultaneous
read and write measurements, strict memory limits and replicated recovery
before broadening this profile.
