# 0050 · Reuse space on a dedicated one-copy owner

A fixed edge can hold an action record after a build output disappears.
The next action lookup must verify every dependency before returning a hit.
This lets a small installation reuse disk without a distributed reference
count or an update to every action shard on each eviction.

## Decision

An operator enrolls a fresh, CAS-only volume under a distinct layout,
index, member identity and RPC profile. Ordinary stores and durable
replicas must never join a pool that may forget data. The edge continues
to check the pinned owner before accepting a response. This profile
supports objects up to 16 MiB on fixed edges and enrolled rolling fleets.
Rolling turnover uses the [versioned wide placement](0053-wide-rolling-cas.md)
with typed CAS identities on both current and historical routes.
The dedicated layout digest binds the same CAS type across additions and
replacements. A candidate must prove its exact turnover identity and
report writable capacity without exposing inventory pages. A prepared
candidate must be empty when first selected. Active roots write to one
owner per digest and may read a still-resident historical copy after a
miss. Old phases never copy or republish payloads as part of a read.

The writer owns one queue entry per resident object. A successful
payload read sets a volatile bit. On pressure a bounded scan gives hot
objects a second chance, considers at most four cold victims in eight
inspections and retires at most one object per admission attempt.
Reopening starts cold in digest order. An acknowledged batch member
cannot be a victim in that same flush.

Account for metadata slots and newly unique chunks after removing a
candidate. Losing a final reference can make an incoming shared chunk
a new physical write. Repeated chunks consume multiple manifest entries
but only one extent. Reuse existing chunks at their verified offsets.
If neither a gap nor the remaining tail fits all new data, place a prefix
of whole missing chunks in an audited, block-isolated gap and append the
remainder. A single removal can free both an interior span and the tail.
Rank only extents below the surviving end for gap reuse. Count the
suffix once as append capacity, and retain the gap even when the first
refill only appends. Tiny records may release less than a block. Consult
the audited end-offset index for the live neighbors of each run of released
chunks. Include old holes between those neighbors before rounding inward
to whole 4 KiB blocks. Keep the largest known span, breaking ties by lowest
offset. This takes at most two tree searches per distinct interior chunk
released and leaves the full segment scan on the recovery path.

Bound replacement to inputs of at most 4 MiB and at most 64
unique missing chunks. Never bridge a live extent, move a neighbour or split a chunk.
Refuse admission if the bounded search cannot find a safe fit.

## Failure and recovery

Commit retirement before reusing any bytes. Sync both regions before
publishing the incoming manifest. Interruption can lose the victim and
leave the new object absent. An uncertain writer stops serving. Reopen
the original store strictly, verify retained data and recover any
unpublished suffix before reuse. A read after retirement can miss,
including one racing a previous action hit. The rolling turnover path
requires fresh dependency proof and disables the optional in-memory
download window. Read popularity is volatile. Clients must be able to
rebuild. [Action shard turnover](0054-action-turnover.md) is a separate
opt-in with independent limits and retires only action records.

The rejected alternatives were an unbounded scan on each full upload,
rewriting objects on read, and tying eviction to a cross-shard action
graph. The bounded policy can refuse a write even when aggregate free
space looks sufficient. Benchmark admission refusals, device operations,
rebuild time and hit retention under sustained churn before broadening
the profile. The [trial](../VERIFICATION.md#one-copy-cas-turnover)
covers pressure and restart on one host.
