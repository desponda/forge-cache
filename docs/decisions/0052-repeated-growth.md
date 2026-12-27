# 0052. Add one-copy storage repeatedly while frontends serve

This decision applies through eight CAS slots. See [wide rolling placement](0053-wide-rolling-cas.md) for larger rosters.

## Decision

A [rolling fleet](../OWNER_ROTATION.md#add-capacity) can append more
CAS slots after it has activated an earlier addition. Keep the enrollment,
original layout and action shards fixed. The eight-slot limit includes
every previous addition. Replacing a fenced disk preserves the slot.
A nonrolling root still supports one addition. Both standard and large
fleets use the same ordered placement history. A large transfer reserves
scratch for one attempt at a time. A missing file may require trying
several owners, all within one deadline. An error after a response has
started stops the walk. See the [historical download test](../VERIFICATION.md#replace-and-expand-a-large-rolling-fleet).

Keep one write destination per digest. An operator can expand without a
stopped cutover or a preliminary bulk copy. The new space takes traffic
as clients write new files. Growth does not immediately free space on a
full disk. Reuploading an older digest at a new home can leave two copies.

## Record the placements that served writes

The original layout and the current number of slots determine where new
writes go. They do not say where an older file might be. Suppose a bucket
moves from slot 0 to 1, then 3 and finally 4. Checking just slots 4 and 0
would lose a file admitted while 1 or 3 was active.

Keep the ordered counts of slots after each addition, including the
initial size and any prepared target. Never record a placement internal
to one multi-slot addition. A change from two slots to four permits
writes at sizes two and four only. Each replacement keeps these counts
and changes the pin at the affected slot in every view.

An initial placement and the first addition retain the exact v1 encoding.
The second addition writes v2 at preparation, before waiting for the
local listeners. Its operation digest binds the sequence of sizes. A
root accepts an append only from the current active parent, with the
same roster prefix and all earlier sizes intact. The size sequence has
at most eight entries. The roster and its phase checksum still fit in
2 KiB. [Upgrade every participant](../OWNER_ROTATION.md#add-capacity)
before that change. A reader that knows only v1 cannot reopen v2.

## Reading across growth

Reconstruct the masks on open or adoption. The routing table has 65,536
buckets. One extra byte per bucket records which slots have ever been
eligible for that bucket. Each RPC captures that immutable view before
contacting storage. On an active root, try the current owner first.
During preparation, keep the previous write target first and include
the new target in case another root has activated. Try remaining bits
from highest slot to lowest. [Placement](0008-weighted-growth.md)
only moves a bucket to a newly appended slot, so that order visits the
more recent placements first. A slot is eligible at most once per
digest. Mutation requests still go to one destination only.

Only a clean miss or an eligible opening disconnect can advance the
search. A wrong pin, malformed response or error after positive read
evidence is terminal. A later attempt has only the remaining RPC budget.
Action proofs recheck every possible earlier source against the current
pins. They cannot keep the only disk alive through a later download.

## Cost and alternatives

A current-owner hit takes one owner lookup per digest. The
[all-bucket test](../../native/service/src/frontend/cluster/disposable/growth/path_cost.rs)
counts eligible destinations when every probe returns a miss. The same
count applies after activation to a hit served only by its initial owner.

| Successive slot counts | Mean probes per bucket | Worst case |
| --- | ---: | ---: |
| 1, 2, 4, 5 | 2.200 | 4 |
| 1 through 8, one at a time | 2.718 | 8 |
| 2, 4, 8 | 2.000 | 3 |

These are uniform bucket counts. Batch requests group positions by owner
on each round. A hot key can repeatedly hit the longest path. Neither
the counts nor a local timing sample establishes device IOPS or network
latency. Measure skewed misses, large batches, a slow historical owner
and pressure before raising the limit.

Keeping every map would grow memory with each append. Looking everywhere
on a miss would contact owners that could never have held the file.
Copying old data before retiring its former placement could reduce
long-term read cost, but needs a separate, bounded protocol for concurrent
uploads, verified completion and recovery after an interrupted copy.
Keep the old sources available until such a protocol exists.
