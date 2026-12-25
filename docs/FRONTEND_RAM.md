# Single-upstream frontend RAM cache

The `frontend` process has one trusted loopback upstream. It can be an owner or a local router. For shared RAM across multiple storage groups without an extra proxy, [configure the router directly](ROUTER_RAM.md). Use direct router caching when a quorum receipt must gate every read. An outer proxy cannot recheck that receipt on a resident hit. It is off by default. Set `FORGE_FRONTEND_RAM_BYTES` on the frontend process, using a decimal byte count from 1 to 268435456 (256 MiB).

    FORGE_FRONTEND_RAM_BYTES=67108864 forge-service frontend 9101 9092

Restart the frontend with the variable unset or set to 0 to disable it and discard its contents. Every frontend starts cold and has its own budget. A router process has a separate budget. Storage owners ignore the setting.

## Read behavior

A successful resident hit can serve a full ByteStream read or a range, including an empty range at EOF. The frontend validates the default-instance identity resource name, SHA-256 digest, declared size, offset and limit before lookup. The cache keys on both digest and size.

An owner reply can populate the cache when the read covers the whole object, which must fit both the configured budget and the 4 MiB object ceiling. The frontend checks frame sizes, total length, SHA-256 and successful stream completion before publishing the entry or sending payload to the client. Short, oversized, corrupt and failed replies leave no entry. Cancellation during an unfinished fill drops its payload. Cancellation after publication leaves the verified entry available. A partial miss and an ineligible full read use the normal relay. The first eligible read waits for complete verification, which can increase its time to first byte. Overlapping cold reads can independently fetch the same digest within transfer admission. A second verified fill reuses an existing entry.

Cache hits can return previously verified immutable bytes after owner eviction, owner loss or loss of access to that owner. The frontend serves the same bytes until its local clock evicts them or the process restarts. Restart the frontend when changing the trust boundary or when an operator needs an eviction to remove every served copy. `FindMissingBlobs`, batch CAS reads, action lookups and updates, uploads and write status continue to consult the owner. Presence and ByteStream availability can therefore differ after owner eviction. The cache performs no writes to the store and keeps its recency bits in memory.

## Memory and delivery

The budget bounds resident payload bytes. There are at most 4096 entries, including empty blobs. The clock gives a recently hit entry one second chance. A hit sets its reference bit. Eviction visits only occupied slots in a bounded queue, clears referenced entries on a pass and removes unreferenced entries until the insert fits. An active reader holds a reference to its verified payload through eviction.

Hits and fills use the existing global four-transfer pool, shared with streaming uploads. At most four additional payload allocations of up to 4 MiB each can be filling or pinned by these transfers outside the resident budget. This is a payload accounting bound. Allow separate memory for the fixed index, the allocator, existing RPCs and transport buffers when sizing the process. Unlike a cold fill, a hit uses no outbound owner read slot. The 25-second frontend read deadline covers owner dispatch, verification and consumption of the stream source. Cancellation drops that source and its payload reference. The existing HTTP/2 response admission remains charged for queued encoded DATA, including after the source has been released.

## Verification

Run on Linux from a clean checkout.

    cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service frontend::ram
    cargo clippy --locked --manifest-path native/service/Cargo.toml --all-targets -- -D warnings
    cargo test --locked --manifest-path native/service/Cargo.toml --test ram_admission

The wire fixture compares the same 11-request sequence with default configuration and a 2 MiB cache. It checks every response against the expected bytes. The owner's `origin` ByteStream counter increases by 11 with the cache disabled and by 2 with the cache enabled. The `joined` counter stays flat. This measures owner RPC savings for one repeatedly read blob. The fixture also checks scope, digest size, clock eviction with zero-window readers, transfer refusal and cancellation, owner loss, authoritative presence and actions after offline eviction, frontend restart, malformed replies and process-local isolation. Unit tests cover the exact key ceiling, second chance, byte pressure and fill eligibility. The fixture provides no latency, device I/O or sustained memory measurement. [Wire test parity](RAM_ADMISSION_TESTS.md) records the fixture history and assertion coverage.
