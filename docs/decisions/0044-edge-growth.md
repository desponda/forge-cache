# 0044. Add capacity to a running disposable CAS

## Decision

Allow one ordered append of standard CAS owners to an immutable
[action-shard layout](0040-disposable-action-shards.md). The service must
use live edges from the start. The existing local authority and static
edge commands retain their original behavior.

The old and new owner arrays share all admission pools. The new routes
come from applying each unit-weight append in order, without exposing
intermediate maps. The workload sees at most two locations per digest
and only one destination for each write. A cache hit never moves a blob.
The action layout and action shard identities do not change.

## Ordering

The controller adds sealed, write-once records to a private directory.
It checks added owner pins and writability before preparing and again
before activating. File sync precedes publication. Directory sync
precedes adoption. Status rechecks the exact placement after waiting.
An uncertain command result requires a fresh status observation.

Every base edge holds a shared directory lock. After publication of the
stage it takes a shared lock on the stage file, installs dual reads, then
releases the directory lock. The controller needs an exclusive directory
lock to activate. A paused base process delays promotion, and a crashed
process releases its locks. A joining listener must observe the records
while holding its directory lock before it can serve.

After durable activation, each prepared edge switches new RPCs to final
writes and releases its stage lock. The controller checks that it can
obtain an exclusive stage lock before reporting successful activation.
Previously admitted base writes can complete on the old owner. All edges
can still read them. These checks establish route uptake only among
cooperating processes. They do not count functioning edges or reserve
future disk space.

## Consequences

Moving every old object would increase write traffic. Instead, an
affected read first tries its primary and can make one alternate lookup
after a miss. Both sets of volumes must remain available. A changed
bucket can need two probes even when cold. A forced upload of a
previously cached digest can leave a duplicate. A write is never retried
on the other placement. There is no claim of a hit after losing the only
copy, no rollback, and no support for publishing another plan over the
first.

The operator must preserve the layout and control directory on stable
local storage. File locks on a single host cannot establish an ordering
across different hosts. A future distributed protocol must provide that
ordering before expanding this deployment model. See the
[runbook](../DISPOSABLE_GROWTH.md) and
[checks](../VERIFICATION.md#grow-live-disposable-edges).
