# Operating a large-object router

Use this profile for SHA-256 CAS objects up to **128 MiB** in the default
instance on a trusted Linux loopback installation. It uses one local
`cluster` authority and starts with 1, 2, 4, or 8 triples of dedicated
storage owners. Each digest maps to one triple. The authority keeps the
action index locally. Use the [large-cluster runbook](LARGE_CLUSTER.md)
for three acknowledgements, or the [large repair runbook](LARGE_REPAIR.md)
for explicit two-ack operation and its live growth procedure.

## Start a placement

1. Prepare fresh private directories for each owner and the action
   authority. Keep the owner `index.large.v1.redb` and `payload.v1.seg`
   together on durable storage. Keep retention, owner tracking, prefill,
   and local replica verification disabled.
2. Create a private scratch directory on the intended mounted filesystem,
   separate from the action directory. Give the router exclusive use of it
   and set `SPOOL` to its absolute path. Both router and owner filesystems
   must support `O_TMPFILE` and read-only reopening through `/proc/self/fd`.
3. Run each command in a separate terminal, using unused loopback ports.
   Set `OWNER1`, `OWNER2`, `OWNER3`, and `ACTIONS` to the prepared paths.
   Start all owners first and wait for them to report readiness. The
   defaults are `FORGE_REQUIRE_EXISTING_STORE=0` and three mirror
   acknowledgements. Startup checks every owner in a fresh placement.

   ```sh
   FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 forge-service "$OWNER1" 19101
   FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 forge-service "$OWNER2" 19102
   FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 forge-service "$OWNER3" 19103
   FORGE_CLUSTER_SPOOL_DIR="$SPOOL" FORGE_MIRROR_ACKS=3 \
     forge-service cluster "$ACTIONS" 19000 19101,19102,19103
   ```

Keep `FORGE_LARGE_BLOBS` and `FORGE_LARGE_INVENTORY` out of the router
environment. Leave router `FORGE_LOCAL_VERIFY`,
`FORGE_CLUSTER_READ_FALLBACK`, and `FORGE_EDGE_REPAIR` unset or `0`. The
router uses serial mirror calls by default. Use the explicit `cluster`
command with the full committed list of triples in order on restart.
This placement excludes `cluster-current`, edges, shared-catalog routers,
and standard offline repair, scrub and reclaim tools. For local two-ack
operation, set `FORGE_MIRROR_ACKS=2` on the authority and use the
[large repair runbook](LARGE_REPAIR.md).

Budget **two 128 MiB scratch files** on the router, shared by large reads
and writes, live growth and automatic repair. Budget **another two
128 MiB files per owner** on its store
filesystem. A router and one triple sharing a filesystem can charge up to
**1 GiB of logical scratch space** together. Provision that space alongside
durable storage quotas (`FORGE_MAX_BYTES` defaults to 1 GiB per owner),
indexes, the action store, filesystem overhead, and operating headroom.
The admission budgets do not reserve blocks or bound process memory.
Scratch files are anonymous and disposable after a process exits.
Recheck the scratch mount, available space, inodes, and permissions before
reopening. [Owner scratch and quota details](LARGE_OBJECTS.md#capacity-and-transfer-cost) ·
[Large repair cost protocol](LARGE_REPAIR_COST.md)

The optional [router RAM cache](ROUTER_RAM.md) admits verified objects of
up to 4 MiB. Reads above 16 MiB verify the full response from a pinned
owner even when RAM caching is enabled. A partial response of at most
128 KiB is buffered for that request. Wider responses use verified
scratch replay.

## Inspect the indexes

The large CAS dashboard is optional and disabled by default. Add
`FORGE_LARGE_INVENTORY=1` to each large owner's command if it is not
already enabled for live growth. Add
`FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=18080` to the authority
command, using a free port distinct from the gRPC ports. On the router
host, run `curl -fsS --max-time 6 'http://127.0.0.1:18080/api/cluster?group=0'`.
The page reports indexed metadata with unknown copy status for an
unreachable owner. A wrong profile or malformed reply fails the page.
Use exact ByteStream readback to check content. [Dashboard views and paging](CLUSTER_DASHBOARD.md#read-a-page)

## Interpret client outcomes

| RPC | Behavior in this profile |
| --- | --- |
| `GetCapabilities` | Advertises the 128 MiB CAS object ceiling and 3 MiB aggregate batch limit. |
| ByteStream `Write` | Objects over 16 MiB use scratch. The router requires the exact declared length, digest, contiguous offsets, a finish frame, and a clean request end before replaying to the pinned triple. Three acknowledgements are the default. In steady two-ack mode, two exact acknowledgements require durable repair debt for the exact digest and length. |
| ByteStream `Read` | A large read, even for a short range, fetches and verifies a whole copy before sending bytes. It can try another pinned owner within the deadline. Scratch replay authenticates every intersecting 64 KiB block. Check terminal RPC status before accepting a response. |
| `QueryWriteStatus` and `FindMissingBlobs` | Check the pinned triple. A complete upload status under the default policy requires all three owners. With an eligible omission in two-ack mode, both confirming replies and matching durable debt are required. Presence can report a miss for a digest with no matching debt during an omission. |
| `BatchUpdateBlobs` and `BatchReadBlobs` | Use these within the 3 MiB aggregate limit. Use ByteStream for larger payloads. |
| `UpdateActionResult` and `GetActionResult` | Action results use the local authority index. A [large action](LARGE_CLUSTER.md#publish-and-read-action-results) may reference 192 MiB of distinct dependencies, with a 128 MiB limit per file and a combined 64 MiB for distinct logs. Updates verify all three required copies per triple under either CAS policy. Gets verify a readable copy of each dependency. |

In two-ack mode, only a socket refusal or reset classified by the authority
can justify omitting a peer. For a sealed upload, it must occur before
local replay starts for that peer. A degraded acknowledgement requires a
fresh attempt at each pin, including during cooldown. A timeout or wire
`Unavailable` causes refusal.
Live growth requires a healthy placement and
zero debt. The bridge freezes debt and requires three copies on the current
triple and on the destination triple when the object moves.

If the router refuses with `RESOURCE_EXHAUSTED`, check active transfer and
scratch use first. Wait for an active replay to finish before retrying. A
cancelled RPC can leave an in-progress filesystem operation holding its
reservation until the operation exits. If there is a local scratch error,
check the mounted filesystem, space, inodes, and permissions. A scratch
error ends the read even when another owner is available.

After an interrupted upload, some or all owners may already have committed
the bytes. Restore the owners required by the current placement. During
a live append a moving digest requires the old and pending triples. After
cutover the newly assigned triple serves it. Call `QueryWriteStatus`
through the authority with the original `uploads/<id>/blobs/<sha256>/<size>` resource. If completion is
absent, replay the same immutable payload from offset zero. For an
interrupted read, discard the incomplete response and issue a fresh read.

## Account for routed range reads

For each large range attempt, the authority requests offset zero and
unlimited length from a pinned owner. That owner's streamed
response authenticates the whole object and then rereads every delivered
extent. A unique-extent 128 MiB object therefore incurs 128 MiB of owner
payload reads for authentication and another 128 MiB for delivery. The
authority receives 128 MiB of payload and checks the exact size and
digest. On the scratch path it writes the full payload, seals the file
after successful owner trailers, and reads each intersecting 64 KiB
proof block to serve the requested range. A short final block reads
through EOF.

Before range buffering, aligned first and last 128 KiB slices of a
128 MiB object each read two proof blocks, or 131,072 bytes, from scratch. Shifting the head and tail
ranges inward by 17 bytes, as in `large-range-cost routing`, touches three
blocks and reads 196,608 bytes. These are logical payload bytes and
positioned-read requests. The process counters also include unrelated
process I/O and provide no device write count.

The buffered path retains at most 128 KiB per admitted partial read
while hashing the whole incoming owner stream. Each attempt captures its
own bytes. The router sends successful response headers only after the
exact length, whole-object digest, and terminal owner status agree.
The same two-slot budget, declared-size reservation, and deadlines apply.
Buffered payload totals at most 256 KiB across both slots, plus transport
buffers and allocator overhead. Response slices keep their charges until
the transport drops them.

For either unaligned slice, the buffer removes 134,217,728 bytes of
scratch writes and 196,608 bytes of scratch reads per successful attempt.
The modeled savings total 134,414,336 logical scratch bytes, or
134,348,800 bytes for an aligned slice. Owner verification and full
payload transfer still apply. These figures describe logical application
I/O. Process I/O, first-byte latency, and physical storage cost require
separate measurements.

## Reopen and verify

Stop the old processes and confirm that the intended volumes are mounted.
Keep all owner files and the authority's placement, membership, and action
database intact. Reuse the owner startup commands with their original
ports and flags. Start the authority with its original spool and the
full committed ordered list, including any appended triples. Set
`FORGE_REQUIRE_EXISTING_STORE=1` on both roles. Use the
[strict reopen command](LARGE_CLUSTER.md#reopen-and-verify) after an append.
Start all three pinned owners per triple when possible. A strict authority
reopen can proceed with **one disconnected endpoint** across the entire
placement. The qualifying failure is a socket-level connection refusal or
reset before the capabilities response headers. Every responding owner
must match its persisted identity and report the exact 128 MiB limit with
a complete capabilities reply. A timeout, an RPC refusal, a wrong profile,
or a second disconnected endpoint fails startup.

After reopening with an owner offline, the router can read from a verified
survivor. With the default policy, new writes to that triple fail until
all three can acknowledge. With two-ack enabled, eligible writes can
succeed with two exact acknowledgements and a durable repair ticket.
Use `repair-status` to check pending debt in that profile. Drain it fully
before restarting with three acknowledgements.
Restore the missing owner on its original volume and port. The router
uses the same profile-bound pin when that endpoint reconnects. A standard
owner with the same ID rejects that pin. Use matching authority and
owner binaries. For unpublished development formats, follow the
[fresh-directory procedure](LARGE_CLUSTER.md#reopen-and-verify).

A large-owner reopen can audit the committed prefix and recover an
unpublished suffix. [Volume verification and recovery](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store)

Before resuming normal traffic, verify exact bytes and terminal status
for known acknowledged objects through the router and directly on each
owner in the assigned triple. Check known action results and their outputs.

Run the [large-router verification commands](VERIFICATION.md#large-object-authorities)
for startup policy, strict restart, scratch exhaustion and cancellation,
replica corruption during action publication, and the isolated 128 MiB
boundary case.
