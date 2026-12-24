# 0009. Serving through a storage owner restart

Start with the [pinned three-member layout](0007-sharded-mirrors.md). Every group must be fully enrolled before using this mode. On the router set FORGE_MIRROR_ACKS=2 to tolerate one unavailable destination per triple. The default remains three. All directories are local and private. Keep membership fixed while serving. Do not enable automatic eviction, reuse disks, restore old snapshots or mix server versions.

## Success rules

- Client reads try one member at a time. Rotate the first choice independently per group, including for hot digests. After a transport outage or timeout, prefer other members for one second. The memory-only hint changes ordering and never excludes a member. On a miss, failure or invalid reply, try the remaining copies. Require a verified full object before returning any bytes.
- Send immutable writes to every member in order. One unavailable or timed-out RPC can be skipped in two-ack mode. Each successful item still requires matching acknowledgements from both others. An invalid reply, item-level error, full store or local admission failure still fails the affected operation. No automatic replay of client writes. A server may commit after a timeout.
- Presence and upload-status queries can skip one unavailable RPC. Every responding owner must confirm the digest. A newly restarted owner can report a miss before repair finishes. Resubmitting correct immutable bytes is safe.
- Mutable actions remain local to one router. Before publishing, verify the full bytes of every output and log on three replicas by default. With two acknowledgements, tolerate a single missing or unavailable copy per dependency. A detected integrity failure blocks publication. An action lookup requires one verified copy per dependency. No RPC read initiates repair.

Replicas store immutable bytes and never elect a writer. Two independent acknowledgements preserve one copy across one additional storage process loss, assuming previously committed storage remains intact on the surviving member. This is not a distributed consensus protocol. A second outage in a group blocks new commits. A router restart interrupts requests, and losing the host or action disk can lose the service. A slow or half-open connection can still consume a caller deadline. The [production gates](../PRODUCTION.md) remain open.

## Recovery

Before reporting a degraded write as successful or publishing an action with a skipped dependency, commit a checksummed digest and size to the action index. The queue holds up to 65,536 distinct digests independently of payload quotas. A single transaction admits up to 4096 entries. A duplicate consumes no new slot. Conflicting sizes, damaged records, capacity exhaustion and uncertain commits cannot produce a successful degraded acknowledgement. The store fences itself on an uncertain commit. A failed client call may leave useful copies without a queued repair.

A single background worker resumes the queue after startup, including when switching back to strict mode. Read at most 16 rows at a time and advance past failures. Before each attempt wait 10 ms plus one millisecond per started 32 KiB of logical input. Skip an attempt when fewer than three shared transfer permits are available. Apply a further 100 ms pause after transport failures. Saturated foreground traffic may delay repairs indefinitely. Observe the pending and drained messages on stderr and verify returning owners directly before taking down another.

Use the same two-buffer [repair algorithm](0007-sharded-mirrors.md) as manual repair. Check all current members, fill only missing copies and reread each repaired object before retiring its record. A concurrent retry of the same immutable digest cannot invalidate verified copies on dedicated non-evicting owners. Placement changes require the router to stop. After a membership change replay each pending digest against its current group. An interrupted completion may rerun verification. Corruption and missing source data require operator intervention. Recovery traffic includes verification reads of all copies and can exceed the logical input rate.

See [rolling restart verification](../VERIFICATION.md#rolling-owner-restarts) for the availability and balancing fixtures.
