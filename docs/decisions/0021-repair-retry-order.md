# Decision 0021. Retry a transiently unavailable repair member first

## Context

The [shared repair queue](0020-catalog-repair.md) allows any two-copy
router to repair a ticket. In fixed owner order, every sweep can
download the same healthy copies before reaching an unavailable member.
Two routers can repeat that work while the same ticket stays queued.

## Decision

Begin in placement order. If a background repair fails with
`Unavailable` or `DeadlineExceeded`, try that member first on the next
attempt for its group, then continue in cyclic placement order. A
wrong-member response cannot set the hint. Keep one slot number per
group, up to eight per router, alongside the existing 100 ms group
backoff. A transient failure defers the group's remaining work on the
current page. Other groups remain eligible. A successful verification
and copy pass restores the usual order. Router restart also clears the
hint.

The hint can outlive the ticket that caused it or point to an owner
that has already recovered. It affects visit order only. Each pass
still checks all three pinned members before writing any missing copy.
A definite miss can be filled and then must pass readback. An
unavailable member, identity mismatch or corrupt copy prevents
retirement for that attempt. Explicit one-object repair keeps placement
order.

Keep the existing page cursor, transfer admission and durable queue.
The 100 ms stall threshold can admit help from another group under
existing transfer limits while the original attempt keeps running.
An interruption can leave some repaired copies already written.
Retirement still compares the active placement, counter and exact
ticket revisions. If another worker retires or renews the ticket, the
older work earns no credit for that row. Only confirmed exact deletions
earn completion credit. After an ambiguous response, check the
committed queue because a deletion may have applied without credit.
[Existing worker pacing and transfer bounds](0013-repair-completion.md)

Keeping fixed order avoids retry state but repeats healthy reads.
Checking all owners concurrently can start those reads before the
unavailable reply arrives and occupies more transfers. A separate
presence sweep adds an RPC and still requires exact verification.
Exclusive catalog claims across owner I/O would add coordination and
recovery work. Use the bounded ordering hint while preserving
independent router recovery.

## Evidence and limits

The saved ARM64 Linux `catalog_presence` runs compared baseline
`2d2c162` with `1cd068c`. Two real routers each completed three gated
sweeps of one 64 KiB object served by scripted loopback owners. The
fixture holds subsequent scans while reading the counters. The
candidate excludes its preliminary source checks and requires six
refusals at the unavailable member, zero repair uploads, and no
retirement while that member is unavailable.

| Unavailable member in placement order | Baseline healthy payloads | Candidate ceilings for the two healthy slots in placement order | Candidate total ceiling |
| --- | --- | --- | --- |
| First | Passed the earlier aggregate guard | 0 and 0 | 0 bytes |
| Middle | 6 payloads, 393,216 bytes | 2 and 0 | 2 payloads, 131,072 bytes |
| Last | 12 payloads, 786,432 bytes | 2 and 2 | 4 payloads, 262,144 bytes |

All three candidate slot cases passed. The positive run prints pass
results without exact byte deltas for the middle and last slots.
[Repeated outage assertions](../../native/service/tests/catalog_presence/repair_meter_slots.rs)

A follow-up run held the next scan on both routers after *each* sweep.
All three positions had exactly two scripted `Unavailable` responses per
sweep. Healthy read attempts, completed reads, payload bytes and probes
did not increase after the first sweep. This measures retry behavior
with live gRPC connections. It leaves partial connection loss open.

The same run passed the middle- and last-slot rejoin cases. Each uses
one router, three transient refusals and the original endpoint and pin
returning with a definite miss. An independent ledger accepts
retirement only after one complete verification payload from each
owner and exactly one 64 KiB upload to the returning owner. It then
requires an exact ticket removal and count decrement from revision 2
to 3, an empty queue observation, direct exact reads on all three
owners, and metrics of three failures and one completion.
[Retirement witness](../../native/service/tests/catalog_presence/repair_meter.rs)

After the middle owner returned, a distinct ticket with the first owner
unavailable triggered no further healthy downloads. The router recorded
a fourth failure, left the new ticket pending and kept the completion
count at one. This checks that a successful pass cleared the old retry
hint before the next ticket.

These checks cover application payloads for one object and one blocked
member. Other routers can still duplicate work. A full transfer pool,
repeated failures or sustained admission can delay queue drain. The
fixtures leave multi-host recovery, sustained fairness, tail latency,
and physical network and storage costs open.
[Production verification gates](../PRODUCTION.md#evidence-required-before-release)
