# 4. Run REAPI directly on the Rust store

The production candidate is a single Rust process. It uses the pinned [REAPI definitions](../../proto/README.md), tonic HTTP/2, Prost messages and Tokio for asynchronous transport. Protox and tonic-prost-build generate bindings at build time. This avoids a system protoc dependency. The existing Node server remains an independent wire oracle and supports builds needing the broader API. Its gRPC handler cannot measure native CAS performance.

## Storage

Use [redb 2.6.4](https://docs.rs/redb/2.6.4/redb/) as the first transactional binary index. Reuse the native CDC splitter and raw segment implementation without the reference Cargo feature. This keeps SQL, Node and the previous metadata format out of the service. A custom hash table and journal could reduce overhead but would require independent recovery and publication protocols. Revisit this choice after measuring index growth, host writes, mixed-load latency and restart time.

Use a fresh private local directory. One writer owns payload.v1.seg and index.v1.redb. Never reuse files from a different store or substitute a stale index. Each object maps to its length and ordered SHA-256 chunk keys. Each unique chunk maps to an offset and length. A successful admission verifies the submitted object and shared chunks, syncs new segment data, then commits the manifest, locations and usage with [Immediate durability](https://docs.rs/redb/2.6.4/redb/enum.Durability.html). The disk must honor flushes. Group accepted items in each BatchUpdateBlobs RPC into one Immediate transaction. Invalid requests and quota failures are handled per item in request order. Sync at most 64 new chunks together before publishing the index. A storage or integrity error fails the RPC. Cancellation while waiting for the writer can prevent admission. After admission begins a lost response leaves the commit outcome unknown to the client. Retry by digest.

Keep the computed SHA-256 next to each missing chunk’s immutable input slice until publication. Admission verifies the whole object first, so a single-chunk object can reuse its verified key. A multi-chunk object still needs each chunk digest. The segment returns the starting offset of each contiguous group after sync. Derive locations from the same slices in order and insert the saved keys. This saves one hash pass over newly appended bytes. It also adds 32 bytes of key data per staged chunk and up to 64 borrowed slices for the current group. A rejected item discards its staged suffix. Existing chunks still require byte verification.

For an uncontended upload, the blocking worker attempts the write immediately. Under contention the same workers drain waiting requests in FIFO order. Group consecutive requests with one eligible item each up to the 3 MiB batch limit, subject to the [retaining owner’s tail budget](0005-offline-eviction.md#concurrent-upload-pressure). Never delay an upload to collect more work. A request with multiple eligible items is a separate transaction. Each waiting request holds its existing storage permit until completion, bounding the queue to eight workers. Skip cancelled requests before group admission. A corrupt duplicate or failed commit can fail every RPC in its group. A waiting caller may still need to reacquire the writer lock to observe its reply.

GET checks the requested size and never updates persistent recency. Read consecutive locations into the final buffer with one positional read per contiguous run. Verify every chunk against its SHA-256 on every request. A single chunk matching the requested digest is already verified.

For multi-chunk objects, also verify the complete digest on a cold read. Remember SHA-256 of the fixed-width object key, length and ordered chunk digests in one of 4,096 volatile slots. Equal fingerprints and freshly verified chunks imply identical bytes under the same SHA-256 integrity assumption as the CAS. A changed manifest, slot replacement or restart requires full verification again. The slot index only chooses a candidate. Equality checks all 32 bytes. This avoids retaining payloads and avoids a second pass over hot data. FindMissingBlobs checks metadata only. The empty object is implicit. The service checks the recorded end on open. Unpublished tails stay charged. Incomplete creation, stale indexes and damaged files need operator investigation. Preserve both files together. There is no automatic repair or eviction. Admissions exceeding any remaining quota fail. A verified duplicate can still succeed.

## Scope and limits

- Linux, IPv4 loopback, trusted local clients only. No authentication, TLS, replication or external service exposure.
- Default instance, SHA-256, identity encoding. GetCapabilities, FindMissingBlobs, BatchReadBlobs and BatchUpdateBlobs. ByteStream and ActionCache support file outputs within the limits below. No directory traversal or Bazel HTTP cache. Unsupported RPCs return UNIMPLEMENTED.
- Advertise the 16 MiB upload limit in `max_cas_blob_size_bytes`. Zero would imply unlimited uploads. A larger declared ByteStream upload returns INVALID_ARGUMENT, previously RESOURCE_EXHAUSTED. Capacity and concurrency can still prevent a smaller upload.
- Maximum 3 MiB total declared bytes per batch, 4,096 items and 4 MiB incoming gRPC messages. BatchReadBlobs accepts up to 4,096 compressor preferences separately from the digest limit. Count enum values before decoding because a one-byte packed value expands to a four-byte integer. Excess preferences return RESOURCE_EXHAUSTED. The protocol specifies INVALID_ARGUMENT for excess batch bytes. The Node reference historically returns RESOURCE_EXHAUSTED. Item failures remain independent.
- Sixteen simultaneous gRPC connections, eight streams per connection, eight admitted storage operations and a 30-second RPC timeout through response headers. A separate 30-second deadline starts when the owner prepares a ByteStream response body. It releases the verified payload and permit if the transport stops polling. Slow readers must finish within that interval or retry. Storage work runs off the async executor. Concurrent readers share the store. An exclusive write holds the lock through sync. These limits do not constitute a process RSS guarantee or protect against untrusted peers.
- FORGE_MAX_BYTES defaults to 1 GiB of segment length plus live encoded action bytes. FORGE_MAX_OBJECTS and FORGE_MAX_PARTS default to 65,536 and 262,144. The index uses a 16 MiB cache target. Its files and temporary space are additional. Measure real space and CPU under churn before sizing a deployment.

The owner can opt into [bounded replacement](0005-offline-eviction.md#opt-in-owner-retention) for ByteStream uploads and grouped batch updates.

## Transport admission

Tonic 0.14.11 limits concurrency per connection through response headers. Sixteen connections could start 128 decoders, and a handler semaphore alone misses both decoding and queued responses. Share eight slots across unary routes to match owner worker capacity. Use a separate eight for ByteStream Read so stalled streams leave unary calls available. The [transport fixture](../VERIFICATION.md#rust-reapi-service) exercises both roles. These initial limits need tuning against mixed Bazel traffic.

Hold a slot through dispatch and the response body. A DATA frame can outlive the body, so each frame shares the slot via bytes 1.12.2 owner-backed storage. Slices and clones keep the charge without another payload copy. This accounts for retained application buffers. Transport copies, kernel buffers, detached storage work and outbound frontend requests have separate lifetimes.

A zero-window peer can hold a slot until reset or disconnect even after the ByteStream source watchdog releases its transfer permit. Eight such responses exhausted unary capacity for longer than 60 seconds in the loopback test. Releasing the charge on a timer would allow new allocations behind stalled responses.

After dispatch returns, allow 45 seconds total for delivery, leaving 15 seconds beyond the owner source deadline. This is an initial policy for trusted loopback clients. Every three seconds one task per connection checks weak references to outstanding permits. It closes both directions of that socket on expiry. Scheduling delays can extend detection. Pruning on insertion bounds each list by the combined admission slots. Each accepted connection uses one additional socket descriptor so shutdown remains possible without a body poll.

Tonic 0.14.11 gives the handler no stream reset handle once the body is handed off. Closing the connection also interrupts healthy streams sharing that socket. A write already admitted may still commit. Recheck CAS presence or action state before retrying. Measure reconnect cost and the effect on multiplexed traffic before widening deployment.

## Large blobs and action results

Tonic 0.14.11 can report a cancelled request body as EOF after a complete message. Its unary decoder and streaming decoder share this behavior. Both roles use a Tower request layer to translate body cancellation to ABORTED before decoding. This keeps the rule independent of RPC paths and adds no payload buffer. Recheck the [publication test](../VERIFICATION.md#rust-reapi-service) without the layer when upgrading Tonic.

Use the pinned [ByteStream schema](../../proto/google/bytestream/bytestream.proto). Four transfers can hold payload buffers at once. Up to 16 additional calls wait in FIFO order for at most two seconds before returning RESOURCE_EXHAUSTED. Waiting uploads do not decode frames or allocate blob buffers. HTTP/2 can buffer data. The 1 MiB connection receive window covers eight 128 KiB stream windows so queued uploads cannot consume all credit needed by active uploads. The separate eight-worker storage limit can also reject work. Immediate rejection at the transfer limit caused missing cache entries during [concurrent Bazel uploads](../VERIFICATION.md#parallel-bazel-action-reuse). Each upload begins at offset zero, uses at most 16,384 frames and buffers at most 16 MiB of payload. A complete upload needs a final frame and a clean end of stream. QueryWriteStatus reports committed blobs. Interrupted uploads must restart. Cold reads verify the full object before returning any 64 KiB slices. [Warm ranges](0010-verified-ranges.md) can reuse a manifest proof and verify only overlapping chunks.

Action results live inline in redb. SHA-256 binds the serialized bytes to the action digest and declared size. Replacing an action releases its previous logical size in the same transaction. An append-only CAS-backed action log would strand bytes on every replacement. Each entry consumes one object slot and one part slot. Allow at most 1 MiB per result, 4,096 repeated entries across the supported result fields and 64 MiB of distinct file and log dependencies to verify. Directory results and inline output bytes are unsupported. Verify dependencies under the write lock before publication and the read lock before serving. A failed replacement retains the previous value.

Opening the previous CAS-only format is supported. Do not downgrade a store with actions to a CAS-only binary. It cannot account for action quotas. The storage format remains experimental.

## Local inventory

`FORGE_INVENTORY_PORT` enables a separate, unauthenticated loopback listener. Use the literal IPv4 address in the startup line. Every local process can inspect these digests. Hyper serves three embedded assets and serde_json encodes metadata. The listener allows four connections with five-second timeouts. With the option unset there is no extra listener, task or snapshot.

`GET /api/inventory` starts one redb snapshot for the service. A new snapshot invalidates the old cursor. Pass the returned `nextCursor` once as `?cursor=...` to continue. Pages contain up to 32 CAS records followed in key order by action results. Refresh after a lost page or HTTP 410. HTTP 503 signals contention. The UI filters the displayed page and retains at most 16 pages. The cursor expires 30 seconds after creation. Idle cleanup runs once per second. Large catalogs can outlast this window.

Enabling inventory adds one metadata scan before the server listens. The scan sums distinct chunk lengths with constant auxiliary space, checks length and extent bounds and fails startup on inconsistent totals. It does not check for overlapping ranges or unowned chunks. Use the offline audit for integrity. A volatile counter tracks bytes appended by successful admissions and bytes removed by eviction. Rebuilding it avoids another persistent counter and keeps older writers compatible. An uncertain index commit disables all new index transactions until restart, including snapshots. The writer signals server shutdown directly, even if the caller has disconnected. A TCP probe alone cannot detect this state. Ordinary capacity rejections and invalid requests leave the listener running.

Each page reports `indexedBytes` for the sum of indexed chunk lengths, `gapBytes` for the remaining space below the committed end, and `segmentBytes` for their sum. Duplicate references add no bytes. An unpublished suffix becomes an interior gap if a later append commits beyond it. Gaps need not be recoverable by bounded compaction.

Opening a snapshot briefly holds the store read lock. Paging uses the pinned revision independently and reads index entries, including inline action metadata. It never fetches segment payloads or verifies artifact health. The segment extent includes gaps and excludes unpublished tails. Action sizes measure encoded results. These totals exclude index files. A pinned revision can delay page reuse and increase index size during writes. A full scan would hold that revision longer and compete with foreground I/O.

## Sharing concurrent reads

Within one server, whole-object ByteStream reads of the same SHA-256 and declared size can share a full verified buffer or a storage error while a load is in progress. Partial reads bypass the whole-object flight table. The four existing transfer permits bound all participants together. Each participant still occupies a blocking slot during the load. Cancellation detaches the caller without interrupting shared work.

The registry drops the entry before releasing the store read lock. This prevents a later read from joining a miss after an upload commits. Retaining completed responses would need separate capacity and invalidation rules. Batch reads, presence checks and actions continue to query the store directly.

## Local read metrics

With `FORGE_INVENTORY_PORT` set, scrape `GET /metrics` on the same loopback address for Prometheus text format 0.0.4. The eight read counters reset on restart. Owners with retention enabled also export [replacement counters](0005-offline-eviction.md#measuring-replacement-under-load). They use fixed outcomes and include no digests, instance names or client identifiers. Scraping reads batch atomics independently, so concurrent requests can make totals briefly disagree. Scrapes do not open inventory snapshots or access storage.

- `forge_cache_batch_read_blobs_calls_total` counts completed handlers by `outcome`. An `ok` response can contain item errors. An `error` includes invalid batch parameters or rejected storage admission and contributes no items.
- `forge_cache_batch_read_blobs_items_total` counts each response item as a verified `hit`, a `miss` for NOT_FOUND, or an `error` for any other failure.
- `forge_cache_batch_read_blobs_verified_bytes_total` sums logical hit bytes, including repeated requests. Empty hits contribute zero bytes.

These three families cover BatchReadBlobs only. They exclude pre-handler transport and decode errors. Client aborts have no counter. Aborts that cancel a handler before it returns leave no sample. They cannot confirm client delivery. With the listener disabled, batch handlers skip accounting.

The registry counts ByteStream participants even when the listener is disabled. `forge_cache_bytestream_reads_total` reports the first participant per load as `role="origin"` and overlapping participants as `role="joined"`. These counts include failed loads and detached callers. They exclude calls rejected before registration and do not measure physical I/O.

Use the wire check below to verify outcomes before comparing collection overhead under load.

## Verification

Run the [native service checks](../VERIFICATION.md#rust-reapi-service). The wire client verifies returned bytes against independently constructed requests across a process restart. Storage tests include corruption, truncation, quota rejection and abandoned tail data. A thread-local system call check covers synchronous writes during reads when procfs is available. These checks cannot prove power-loss safety, NVMe endurance or scale-out.

## Upload queue timing

When inventory is enabled, expose six batch process counters on the owner. All have prefix `forge_cache_upload_` and suffix `_total`. Use deltas between two scrapes within one process. Each scrape copies the six counters under a separate mutex, releases it before formatting, and never needs the store or queue lock. With inventory off the queue skips timing. Each queued call holds at most one timestamp. There are no per-key labels or sample buffers.

| Name | Counted work |
| --- | --- |
| direct_calls | BatchUpdateBlobs calls that reached storage without entering the FIFO |
| queued_calls | Calls included in a storage flush after entering the FIFO |
| flushes | Completed storage attempts, once per group including direct calls |
| failed_flushes | Attempts returning a whole-group error. Per-item refusals do not increment this counter |
| queue_wait_nanoseconds | Sum over participating queued calls from enqueue through dispatch under the writer lock |
| service_nanoseconds | Time in storage admission, once per flush including synchronous replacement |

A flush can perform multiple commits or none. Count participating calls only when the flush finishes. Exclude calls with no eligible items, cancellation observed before dispatch, ByteStream and action writes. A caller disconnected during an operation still contributes. Wait times overlap across calls. Divide total wait by queued plus direct calls for average wait including zero waits, or by queued calls alone for the conditional mean. Divide service time by flushes. Handle zero denominators and process restarts separately. These clocks exclude transport, decoding, time before enqueue, reply delivery and any subsequent lock reacquisition. Neither counter is a lock fairness measure. See [mixed load v1](../VERIFICATION.md#mixed-load-v1).

A [mixed upload](../MIXED_UPLOADS.md) adds two inventory counters,
`forge_cache_mixed_upload_flushes_total` and
`forge_cache_mixed_upload_stream_calls_total`. Count the mixed storage
attempt once and its participating ByteStream calls, including failed
attempts. A read-only decline contributes neither. The same attempt
contributes once to the batch flush and service totals, including time
spent on streams. Only batch calls contribute to batch call counts
and queue wait. These counts do not establish a device sync.
