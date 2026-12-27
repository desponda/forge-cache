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

## Independent groups of edges

Keep the layout and control state on stable local storage. File locks
only coordinate processes on the same host. For two to eight groups,
initialize one durable root per group and bind all roots to the same
ordered membership before serving. Each stage includes the roster
digest. Activation requires a report from every enrolled root covering
the same base, roster and stage. A prepared report proves that local
edges adopted dual reads. An active report is also sufficient, allowing
a lost response to be resolved by checking status and resuming. Require
all active reports to declare completion.

These reports rely on trusted transfer, a fixed set of participants and
monotonic local records. Never serve a restored, copied or reset root.
An unavailable member can stall the change. Do not infer that a silent
member has stopped serving. A host quorum alone could let a base-only
edge miss a new write. A shared placement service with fenced leases
would allow membership changes but adds another service to operate.
This protocol keeps coordination off the request path and accepts a
manual barrier and no membership changes. See the [single-root
guide](../DISPOSABLE_GROWTH.md), [fleet guide](../DISPOSABLE_FLEET.md)
and [checks](../VERIFICATION.md#grow-live-disposable-edges).
