# Decision 0023. Share the team listener and bound metadata bursts

## Requirements

Keep a Bazel endpoint usable when a router worker exits. A single team
installation should have predictable process and memory costs. Preserve
the existing receipt, repair and ambiguous-write rules.

## Decision

A Linux supervisor binds one loopback socket. Two independent router
processes inherit the listener and accept connections directly. Each pins
the same bootstrap identity, reads the current catalog and enforces its
own admission and RAM limits. The supervisor checks readiness, bounds
replacements and reaps workers. See the [pool contract](../QUORUM_POOL.md).

A proxy would add another data path to every large read. Separate ports
would put endpoint selection and worker recovery on each client. The
shared socket avoids both costs. It also leaves a single host and
supervisor failure domain. Connections stay on one worker until they end.
A replacement cannot rescue an interrupted stream or decide whether a
write committed. Keep retries with the caller.

The [three-job trial](../VERIFICATION.md#shared-endpoint-and-storage-recovery)
found cache failures during successful builds. Immediate rejection after
four concurrent metadata operations left only two of six cold actions in
the catalog. Reducing build parallelism hid the failure. Raising active
concurrency would increase pressure on voters.

Keep four operations active per client and admit up to 16 FIFO waiters for
250 ms each before endpoint selection. Check size before admission. The
[transaction limits](../QUORUM.md#publication-and-limits) allow at most
17 MiB of retained transaction data in a full queue per client, excluding
allocator and caller state. The pool multiplies per-worker budgets by two.
Reject excess or expired requests before transmission. Never replay
ambiguous mutations to recover a slot.

## Successive losses

A replacement may already be serving while its announcement waits for
the supervisor. A combined readiness check that fails on the first
child error can shut that worker down if its sibling exited in the same
poll interval. During replacement, sample the sibling and read the new
worker's readiness before deciding which slot failed. Keep a ready
replacement and charge the failed sibling's own restart budget. Stop
when there is no ready worker or the restart budget is exhausted.
The [two-worker regression](../VERIFICATION.md#successive-worker-failures-at-the-readiness-boundary)
forces this ordering with child pipes and a real catalog.

## Evidence and limits

Two three-job runs completed cold publication and exact warm reuse,
including after replacing a worker. One also kept an owner and voter
offline together during an edit. This qualifies short bursts at the
tested concurrency. Measure queue saturation, long-lived connection
imbalance and interrupted calls under load before extending the claim.
