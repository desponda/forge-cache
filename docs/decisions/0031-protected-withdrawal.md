# 0031. Keep a download window during manual receipt withdrawal

## Decision

Offer an explicit one-way upgrade on an active, unmarked, standard
two-acknowledgement catalog. Drain clients for activation. The v4
CONFIG uses the v3 layout with a new magic value. Older binaries
must reject it. Activation advances the receipt serial and preserves
placement. The new format remains in force across cancellation and
subsequent placement changes.

[Manual withdrawal](0027-receipt-retirement.md) can otherwise erase a
receipt while a client still holds a successful action result. The
owner may have the file, yet the next download fails because the router
can no longer authorize the read.

In v4 a marked file, Tree descriptor or child makes a dependent action
lookup miss. Publication cannot introduce a new reference. Unmarked
hits still finish the owner check and compare CONFIG with the original
action snapshot. Direct CAS reads can continue to use marked receipts.
The metadata check after owner I/O orders a successful proof before
a conflicting mark. Even an unbatched lookup begun before activation
must honor that comparison.

Retirement confirms the exact mark, receipt versions and absence of
selected repair work. It then waits 60 monotonic seconds without a
transaction or an owner permit. A second confirmation supplies a fresh
snapshot for the bounded action scan. Removal still requires the
conditional accounting transaction. Changing or recreating the mark
invalidates a waiter. Starting a new process always costs another
full minute. There is no shared wall clock or persisted timer.

## Consequences

A per-hit lease would require writes or synchronized renewal traffic
on a popular read path. Router-local timers would lose state during a
restart. Waiting on the infrequent, explicit retirement operation keeps
hit traffic read-only. Standard two-copy streaming hits incur an extra
catalog read, including before upgrade. A mark can suppress useful hits
on a still-referenced output until the operator cancels it.

The delay begins after the retiring worker confirms the mark. A queued
response or a slow client can use up that interval. This cannot promise
a minimum interval from client receipt or protect against loss of all
copies. At most 16 receipts can be marked at once. Even ignoring scan
time, this limits progress to 16 receipts per minute. Automated eviction
and a scalable replacement for the complete action scan remain open.

See the [operator procedure](../QUORUM_TURNOVER.md) and
[delayed download tests](../VERIFICATION.md#delayed-downloads-during-retirement).
