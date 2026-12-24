# Keep one durable repair ledger for local edges

## Decision

Keep three acknowledgements as the edge default. In the [optional two-owner profile](../EDGE.md#degraded-writes-during-owner-restarts), each edge still sends immutable data directly to owners. Route only repair metadata to the action process. A private ledger per edge would require discovering, fencing and draining every edge before relocating shards. Forwarding every upload would put one process back on the payload path.

The existing authority holds the exclusive database handle. It writes the whole repair batch in one immediate transaction. Repeated keys with equal lengths are idempotent. Capacity errors and conflicting sizes cannot commit a prefix. Only after commit may the authority return a receipt for that request. An interrupted call can leave copies or committed work even when the edge cannot reply. A status query cannot create a repair record. The repair worker verifies the assigned copies before removing an obligation.

## Limits

The Linux abstract socket uses the existing authority identity and is limited to the same local user and network namespace. This assumes trusted local processes. No additional filesystem state is needed. A probe at startup confirms both processes selected this mode. No new listener is created in strict mode.

The authority admits four repair handlers, each with a two-second deadline. Excess connections close before body allocation. A request contains at most 4096 digest and size pairs and at most 163918 bytes. The reader allows one extra byte to detect overflow. A receipt is 33 bytes. Storage calls use the existing worker pool and retain permits through blocking work even if the handler goes away. These bounds exclude kernel queues, allocator slack and database working memory.

An unavailable listener, timeout, invalid receipt or failed transaction cannot confirm degraded success. A timeout can leave the outcome uncertain. The edge reports failure and clients may retry immutable data. Operator recovery still depends on the action volume. This is a single-host restart experiment.
