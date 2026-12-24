# 0007. Static sharding and three-way CAS mirroring

Experimental, trusted Linux loopback only. This extends the [one-owner prototype](0006-frontend-storage.md) so that placement, replication and recovery can be tested with separate processes and directories on one machine. Use the same binary everywhere.

## Placement contract

Each ordered group contains three distinct, dedicated owner ports. Start with 1, 2, 4 or 8 groups. This initial layout can be extended by [offline weighted growth](0008-weighted-growth.md). The first byte of the SHA-256 digest selects one of 256 virtual buckets. Bucket modulo group count gives the zero-based group. Whole blobs go to owners, which independently perform chunking and share identical chunks within their own local stores. Related blobs in different groups can lose some deduplication. Simple round-robin balancing across owners would route dependent reads to arbitrary stores.

The router persists a canonical versioned port map with a SHA-256 checksum in placement.v1 in a fresh action directory. On every start it validates the map, then syncs the file and directory before serving RPCs. Matching bytes alone can survive an interrupted creation in the page cache. Reopen with the exact committed groups, order and ports including any appended triples. A damaged or changed map fails closed. The router uses the native store lock for its local action index. Never assign two routers independent action directories for the same client namespace.

Use dedicated standard owners with automatic eviction disabled. Keep all binaries on the same revision. Do not mix older owners that ignore identity values or allow offline eviction during service. Use private directories, trusted processes and fixed ports.

## Member identity and recovery

A standard owner assigns 32 random bytes from the Linux OS once in an immediate index transaction. The single row includes a domain-separated checksum. An existing malformed row prevents open. Older stores without a table get a new identity. A committed identity survives restarts with no additional writes on discovery or reads. A full volume clone also copies the identity. Never operate clones of the same member.

On first start contact every owner sequentially with a three-second timeout per Capabilities call and require distinct IDs. On later starts use the pinned list even during outages. Each internal RPC carries the expected identity in the replica header. Admission rejects a mismatch, a duplicate header, another router, a frontend or a retaining owner before dispatch. Direct local calls remain available. These checks do not authenticate callers or establish health. A restored old snapshot with the same identity is indistinguishable from the original.

Store the ordered identities and a nonzero generation in members.v1 with a SHA-256 checksum covering the canonical port map and membership. The bounded file lets a separate repair command use the current mapping while the action store is locked. Serializing the list only in the action index would require stopping the router for ordinary repairs. Startup and offline changes take an exclusive placement file lock. Startup releases it after opening the local action store. Single-object repair takes a shared lock for its duration. Replacement additionally requires exclusive access to the action store and both surviving source stores.

[Rebuild](../VERIFICATION.md#replacing-a-mirror) copies the union of both surviving inventories, including partial writes. Scan 32 entries per page and verify each source blob, even on duplicates. Reject foreign shards or action entries in these dedicated stores. Scan the destination again for count and payload integrity and check every stored action dependency assigned to this shard. Content missing from both survivors without a referencing action cannot be detected. A partial upload may still need a client retry to complete the other mirrors.

The job opens four stores with 16 MiB index caches each. It processes one object at a time with up to two complete 16 MiB payloads during duplicate comparison plus storage scratch and bounded metadata. Work scales with survivor bytes and action references. There is no time or bandwidth guarantee. Sync the destination directory and its parent before publishing. Write and sync members.pending, atomically rename over members.v1, then sync the action directory. The next publisher discards an abandoned staging file. Startup revalidates and syncs the selected snapshot and directory. Before rename the old assignment remains. After rename a sync failure leaves cutover uncertain. Keep both volumes and verify the visible assignment after recovery. A local generation cannot fence a rolled-back disk or coordinate independent routers.

## Reads and writes

The following acknowledgement rules describe the default. See [rolling owner restarts](0009-rolling-restarts.md) for opt-in two-member operation and automatic repair.

- Split unary CAS requests by shard, preserving per-item status, duplicates and caller order. Process one group and one member at a time. Only unresolved items continue to the next member on reads. Check digest identity, size, identity encoding and bytes. Prefer a verified copy over an error and report corruption if no valid copy can be found after detecting bad data.
- ByteStream buffers a complete upload through clean EOF and verifies its digest before forwarding. A read checks a complete replica or an [authenticated block interval](0010-verified-ranges.md), including the final stream status. Retry from the beginning of the interval with the next member. No prefix from a failed member reaches the caller.
- A successful immutable write requires all three members to acknowledge. A failed call can leave an arbitrary subset committed. No automatic write retries. FindMissingBlobs requires presence at all three, and QueryWriteStatus requires three complete replies for the expected size. These are admission checks. Only a verified read establishes payload integrity. A client can resubmit the original bytes by digest after a partial commit.
- Keep mutable action results on one authority. Updating an action verifies every distinct file and log dependency on all three members before the local transaction. Fetching an action verifies at least one copy of every dependency. Cap the dependency set using the existing file count and 64 MiB total output limits. Withholding the final replica prevents a new action from replacing a valid one. If the router or its disk fails, there is no automatic action failover. Blindly mirroring mutable updates would allow stale results to win after a partial commit.

## Resource and failure bounds

Share the [one-owner transport budgets](0006-frontend-storage.md#loopback-prototype) across all destinations. Four outgoing unary bodies, four stream transfers, four upload bodies and eight outgoing Read bodies share process-wide limits. A channel per destination has its own connection retirement registry. Inbound admission and storage task limits still apply. Check action dependencies sequentially with one transfer slot per blob. A 16 MiB read buffer can be reused across attempts. A 3 MiB upload batch can have one outbound group copy in addition to the original request and encoded transport data.

Bound individual replica RPCs to five seconds and retain the server request timeout. Several slow peers can exhaust the overall deadline before every destination is tried. Sequential fanout limits queued memory and makes partial writes explicit, at the cost of additional latency. Reads rotate the first choice among available members in each group. A healthy read never schedules repair or payload refresh.

Run the [explicit one-blob repair](../VERIFICATION.md#sharded-mirrors) for missing replicas. Preflight every copy before writing. Refuse corrupt, unavailable or entirely missing sets. [Retain one source](0013-repair-completion.md) plus transport state, write only to missing destinations, and verify each with a separate full read. An interrupted repair may leave earlier copies restored. Rechecking is safe for immutable data. Schedule only one repair command at a time to bound aggregate maintenance traffic.

## Qualification

The [production contract](../PRODUCTION.md) requires independent hosts, authenticated placement, durable quorum metadata, stale-owner fencing, repair bandwidth controls and recovery under network partitions. None follows from three local directories. The static mode has no online rebalance, distributed inventory, background scrub or failover of the action authority. Test topology transitions and moving a shard with concurrent readers before enabling any automatic placement change.
