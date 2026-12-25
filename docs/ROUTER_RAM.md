# Router RAM read cache

The cluster router can keep a bounded, volatile copy of verified CAS payloads
in process memory. Its cache is shared across the router's owner groups and
route generations. Keys are exact digest-and-size pairs, so a payload verified
through one backend can satisfy a later read through another backend in the
same trusted CAS domain.

The cache is off by default. Set a positive byte budget on each router process
to enable it:

```sh
FORGE_FRONTEND_RAM_BYTES=67108864 \
FORGE_FRONTEND_RAM_ADMISSION=second-hit \
FORGE_INVENTORY_PORT=0 \
forge-service cluster "$ACTION_DIR" 9092 9101,9102,9103 9111,9112,9113
```

`FORGE_FRONTEND_RAM_BYTES` accepts `0` through `268435456` bytes. Zero disables
resident caching; the maximum is 256 MiB per router. `FORGE_FRONTEND_RAM_ADMISSION`
accepts `first-hit` (the default) or `second-hit`. The value is checked even
when the byte budget is zero. With `first-hit`, a complete verified miss can
publish immediately. With `second-hit`, the first verified miss is probationary;
a later complete verified fill is required before publication. A probationary
payload does not count against resident bytes.

The budget covers indexed payload bytes. Resident metadata, response buffers,
in-flight reads, allocator state, and general process memory are separate.
The frontend cache's existing object-size and slot limits also apply: only
objects up to 4 MiB and within the configured resident capacity are eligible.

## Read and trust behavior

The router uses a resident hit for `BatchReadBlobs` and `ByteStream` reads. A
miss fills the cache only when the request covers the complete object and the
owner reply reaches clean EOF with the exact declared size and SHA-256 digest.
Partial ranges, partial replies, errors, and mismatched payloads never publish
a cache entry. A partial miss is relayed using the normal router path.

The cache does not replace the router's placement, membership receipt, request
validation, presence, write, or repair checks. It does not make an absent CAS
object present, complete a repair, or establish that an owner is healthy. A
resident hit can serve while its owners are unavailable, but a cold miss still
needs a reachable owner. Caches are process-local: another router cannot use
this router's entries, and restart clears all entries and admission history.

Use this only where every client and owner behind the router belongs to the
same trust domain. CAS verification proves that returned bytes match the
requested digest and size; it does not provide tenant isolation or access
control.

## Multi-group operation and observation

One budget is shared across all groups in a router. Adding groups or changing
the committed generation does not multiply the configured capacity. Each router
process has its own independent budget and counters. Entries are evicted by the
cache's bounded clock policy when new verified objects need space; eviction
causes a later owner read, not a durability change.

Set `FORGE_INVENTORY_PORT` to expose the router's existing loopback `/metrics`
endpoint. The router RAM counters are process-local observations and reset on
restart. They describe cache lookups, verified fills, failures, resident bytes,
resident keys, and evictions. They cannot attest to owner durability, quorum,
repair completion, client delivery, total process RSS, or physical disk I/O.
Keep the existing membership, repair, and owner health evidence when evaluating
cache behavior.

For a rollback, restart the router with `FORGE_FRONTEND_RAM_BYTES=0`. This
removes volatile entries and returns reads to the existing owner route. Keep a
valid `FORGE_FRONTEND_RAM_ADMISSION` value, since it is checked even when the
cache is disabled.
