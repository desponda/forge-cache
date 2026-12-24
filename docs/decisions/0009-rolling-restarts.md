# 0009. Serving through a storage owner restart

Start with the [pinned three-member layout](0007-sharded-mirrors.md). Every group must be fully enrolled before using this mode. On the router set FORGE_MIRROR_ACKS=2 to tolerate one unavailable destination per triple. The default remains three. All directories are local and private. Keep membership fixed while serving. Do not enable automatic eviction, reuse disks, restore old snapshots or mix server versions.

## Success rules

- Client reads try one member at a time. Rotate the first choice independently per group, including for hot digests. Prefer other members for one second after unavailability and ten seconds after a deadline failure. The memory-only hint changes ordering and never excludes a member. On a miss, failure or invalid reply, try the remaining copies. Require a verified full object before returning any bytes.
- Normally send immutable writes to every member in order. One unavailable or timed-out RPC can be skipped in two-ack mode. Each successful item still requires matching acknowledgements from both others. An invalid reply, item-level error, full store or local admission failure still fails the affected operation. No automatic replay of client writes. A server may commit after a timeout.
- Presence and upload-status queries can skip one unavailable RPC. Every responding owner must confirm the digest. A degraded upload-status reply also requires a matching durable repair entry. Without one, return a miss so an interrupted upload cannot bypass repair enrollment. This can cause a redundant retry for a previously healthy upload. A newly restarted owner can report a miss before repair finishes. Resubmitting correct immutable bytes is safe.
- Mutable actions remain local to one router. Before publishing, verify the full bytes of every output and log on three replicas by default. With two acknowledgements, tolerate a single missing or unavailable copy per dependency. A detected integrity failure blocks publication. An action lookup requires one verified copy per dependency. No RPC read initiates repair.

Replicas store immutable bytes and never elect a writer. Two independent acknowledgements preserve one copy across one additional storage process loss, assuming previously committed storage remains intact on the surviving member. This is not a distributed consensus protocol. A second outage in a group blocks new commits. A router restart interrupts requests, and losing the host or action disk can lose the service. A slow or half-open connection can still consume a caller deadline. The [production gates](../PRODUCTION.md) remain open.

## Connected owners that stop responding

In two-ack mode, a foreground RPC reporting deadline exceeded starts a ten-second cooldown for that member in its group. Repeatedly waiting five seconds per dependency could otherwise exhaust a client deadline. An ordinary unavailable response only changes read order. Cooldown is local to one router and uses a monotonic clock. Concurrent observations can extend it. The next request after expiry tries the member normally.

During cooldown a write, presence query, upload-status query or action dependency check can omit that call. The omission consumes its single permitted failure. The remaining two must both succeed. Never use the hint to exclude a fallback from a payload read. Repair ignores cooldown and still requires three verified copies. A stale hint may delay use of a recovered owner, cause a redundant repair, or fail a request when another member is unavailable. Restart clears all hints.

## Recovery

Before reporting a degraded write as successful or publishing an action with a skipped dependency, commit a checksummed digest and size to the action index. The queue holds up to 65,536 distinct digests independently of payload quotas. A single transaction admits up to 4096 entries. An action with more degraded dependencies returns resource exhaustion. A duplicate consumes no new slot. Conflicting sizes, damaged records, capacity exhaustion and uncertain commits cannot produce a successful degraded acknowledgement. The store fences itself on an uncertain commit. A failed client call may leave useful copies without a queued repair.

A single background worker resumes the queue after startup, including when switching back to strict mode. Read at most 16 rows at a time and advance past failures. Before each attempt wait 10 ms plus one millisecond per started 32 KiB of logical input. Skip an attempt when fewer than three shared transfer permits are available. Apply a further 100 ms pause after transport failures. Saturated foreground traffic may delay repairs indefinitely. Observe the pending and drained messages on stderr and verify returning owners directly before taking down another.

Use the same two-buffer [repair algorithm](0007-sharded-mirrors.md) as manual repair. Check all current members, fill only missing copies and reread each repaired object before retiring its record. A concurrent retry of the same immutable digest cannot invalidate verified copies on dedicated non-evicting owners. Placement changes require the router to stop. After a membership change replay each pending digest against its current group. An interrupted completion may rerun verification. Corruption and missing source data require operator intervention. Recovery traffic includes verification reads of all copies and can exceed the logical input rate.

See [rolling restart verification](../VERIFICATION.md#rolling-owner-restarts) for the availability and balancing fixtures.
