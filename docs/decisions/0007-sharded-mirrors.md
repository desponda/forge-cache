# 0007. Static sharding and three-way CAS mirroring

Experimental, trusted Linux loopback only. This extends the [one-owner prototype](0006-frontend-storage.md) so that placement, replication and recovery can be tested with separate processes and directories on one machine. Use the same binary everywhere.

## Placement contract

Each ordered group contains three distinct, dedicated owner ports. Use 1, 2, 4 or 8 groups. The first byte of the SHA-256 digest selects one of 256 virtual buckets. Bucket modulo group count gives the zero-based group. Whole blobs go to owners, which independently perform chunking and share identical chunks within their own local stores. Related blobs in different groups can lose some deduplication. Simple round-robin balancing across owners would route dependent reads to arbitrary stores.

The router persists a canonical versioned port map with a SHA-256 checksum in placement.v1 in a fresh action directory. On every start it validates the map, then syncs the file and directory before serving RPCs. Matching bytes alone can survive an interrupted creation in the page cache. Reopen with exactly the same groups, order and ports. A damaged or changed map fails closed. The router uses the native store lock for its local action index. Never assign two routers independent action directories for the same client namespace.

Use standard owners with automatic eviction disabled. Cluster requests carry a role marker so this build rejects loops through a router or frontend and rejects retaining owners. The marker is a configuration check. It provides no authentication or persistent owner identity. Treat the private directories, process launch and port assignments as trusted. The router connects lazily, so a listening socket does not establish replica health. Never reuse an owner port for another store or run offline eviction during service. Changing membership needs a migration protocol with ownership epochs. Editing the file or reordering groups is unsupported.

## Reads and writes

- Split unary CAS requests by shard, preserving per-item status, duplicates and caller order. Process one group and one member at a time. Only unresolved items continue to the next member on reads. Check digest identity, size, identity encoding and bytes. Prefer a verified copy over an error and report corruption if no valid copy can be found after detecting bad data.
- ByteStream buffers a complete upload through clean EOF and verifies its digest before forwarding. A read checks a complete replica, including the final stream status, before emitting even a range. Retry reads from zero with the next member. No prefix from a failed member reaches the caller.
- A successful immutable write requires all three members to acknowledge. A failed call can leave an arbitrary subset committed. No automatic write retries. FindMissingBlobs requires presence at all three, and QueryWriteStatus requires three complete replies for the expected size. These are admission checks. Only a verified read establishes payload integrity. A client can resubmit the original bytes by digest after a partial commit.
- Keep mutable action results on one authority. Updating an action verifies every distinct file and log dependency on all three members before the local transaction. Fetching an action verifies at least one copy of every dependency. Cap the dependency set using the existing file count and 64 MiB total output limits. Withholding the final replica prevents a new action from replacing a valid one. If the router or its disk fails, there is no automatic action failover. Blindly mirroring mutable updates would allow stale results to win after a partial commit.

## Resource and failure bounds

Share the [one-owner transport budgets](0006-frontend-storage.md#loopback-prototype) across all destinations. Four outgoing unary bodies, four stream transfers, four upload bodies and eight outgoing Read bodies share process-wide limits. A channel per destination has its own connection retirement registry. Inbound admission and storage task limits still apply. Check action dependencies sequentially with one transfer slot per blob. A 16 MiB read buffer can be reused across attempts. A 3 MiB upload batch can have one outbound group copy in addition to the original request and encoded transport data.

Bound individual replica RPCs to five seconds and retain the server request timeout. Several slow peers can exhaust the overall deadline before every destination is tried. Sequential fanout limits queued memory and makes partial writes explicit, at the cost of additional latency. Reads start at the first member, so hot groups can skew load. A healthy read never schedules repair or payload refresh.

Run the [explicit one-blob repair](../VERIFICATION.md#sharded-mirrors) for missing replicas. Preflight every copy before writing. Refuse corrupt, unavailable or entirely missing sets. Keep at most two object buffers plus transport state, write only to missing destinations, and verify each with a separate full read. An interrupted repair may leave earlier copies restored. Rechecking is safe for immutable data. Schedule only one repair command at a time to bound aggregate maintenance traffic.

## Qualification

The [production contract](../PRODUCTION.md) requires independent hosts, authenticated placement, durable quorum metadata, stale-owner fencing, repair bandwidth controls and recovery under network partitions. None follows from three local directories. The static mode has no online rebalance, distributed inventory, background scrub or failover of the action authority. Test topology transitions and moving a shard with concurrent readers before enabling any automatic placement change.
