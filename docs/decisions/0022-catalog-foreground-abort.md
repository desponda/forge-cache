# Decision 0022. Fence foreground abort after pending destination loss

## Context

[Online catalog growth](0019-online-catalog-growth.md) keeps the current
placement authoritative while a pending triple receives moving objects.
Prepare requires an empty [shared repair queue](0020-catalog-repair.md)
and temporarily requires full replication. A stopped pending owner can
block moving uploads even when the original placement can serve them.

Continuing on the original triple during prepare would allow activation
to strand a newly acknowledged object. Keeping every abort operator-only
preserves the fence but prolongs a write interruption after a confirmed
destination disconnect. Using general RPC failures as a trigger would
also abandon appends due to overload, application refusals, or latency.

## Decision

Allow a moving CAS batch update or ByteStream upload in an enrolled
two-copy catalog to propose an abort after a typed transport disconnect
from a pending destination. The router examines the owner RPC's error
source chain for a `std::io::Error` of kind `ConnectionRefused` or
`ConnectionReset`. The resulting marker stays in-process. A gRPC code
or message, elapsed deadline, identity or integrity failure, quota or
local admission refusal never qualifies by itself. If a destination
already refused a valid batch item, a later disconnect does not trigger
the abort for that request. Return the observed per-item refusals and
mark all remaining valid items unavailable. No original-owner operation
or publication follows that failed batch. Current-triple failures remain outside
foreground abort. The strict three-copy policy retains operator-only
abort.

The abort compares both the admitted CONFIG modification revision and
the exact prepared bytes. Its successor preserves current members and
generation, removes the pending route and increments the durable abort
counter. That CONFIG change fences the worker claim and distinguishes a
later prepare using identical ports and weight. A transaction attempt is
followed by a linearizable read. Require a newer revision with those
exact successor bytes. Recover a lost mutation response through this
read, without transport replay. If activation or a different prepare
wins, fail the affected request and use the latest placement for a fresh
request.

Concurrent admitted writers can observe the same exact abort after
losing the compare. Each makes at most one abort proposal for its
admitted revision and checks the observed successor before using the
original placement. A writer whose router has already moved beyond its
admitted prepare cannot use that stale revision to abort again. Keep
the existing transfer and metadata limits. The destination attempt,
abort confirmation and current-owner work share the moving write's
five-second window. Later receipt publication has its own bounded work.

An abort is a routing decision. Acknowledgement still requires verified
bytes and the active owner and catalog rules. If two active owners
acknowledge with one eligible omission, the receipt and repair ticket
commit together. An abort creates no debt for the discarded destination.
Any active repair debt blocks a new prepare until it drains. Already
admitted writes can leave immutable copies on the discarded target.
They occupy space and confer no publication authority. A later append
can reverify useful copies and fill misses from the current placement.

## Evidence and limits

The Linux fixtures exercise connection refusal and established reset,
two-copy and strict behavior, bad input and identity, mixed batch
refusals, and concurrent upload receipts through one abort. Catalog
fixtures cover a lost abort response, activation winning the compare,
and a stale writer racing an identical new prepare.
[Wire fixtures](../../native/service/tests/catalog_presence/rollback_fixture.rs) · [Catalog race fixtures](../../native/service/src/frontend/cluster/catalog/operations/tests/abort_race.rs)

The recorded `batch-first` and `stream-first` guest runs each verified
seven published blobs, one action and one abort with zero repair tickets.
Each checked 21 original copies after process reopen and 21 destination
copies after a successful new append. This establishes process recovery
within one running guest. Cold reboot, independent host loss, outage
latency and reclamation remain open.
[Guest evidence and runbook](../QUORUM_DRILL.md#pending-destination-loss-and-retry)
