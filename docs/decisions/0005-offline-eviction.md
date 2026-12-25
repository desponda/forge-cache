# 5. Reclaim unused segment tails offline

An immutable segment can be full even after objects lose their last reference. First support explicit eviction with a single offline owner. The operator chooses a SHA-256 digest. No read updates recency, copies payload or initiates eviction. This is a recovery and testing tool. The server still rejects new data when full.

## Operator contract

Stop the server. Use only an authoritative, private store with its original index and segment together. Never use a restored stale index, even if the files appear internally consistent. Keep a backup before destructive maintenance. Set the same capacity environment variables as the server. From a release build on Linux use

    forge-service maintenance preview DIR SHA256
    forge-service maintenance evict DIR SHA256
    forge-service maintenance trim DIR

Preview runs the same offline audit as eviction. It leaves manifests, actions and segment bytes in place. Like other maintenance commands, opening the index can trigger database recovery. A missing digest reports `found=0`. For a present digest, read the fields as follows.

| Field | Meaning |
| --- | --- |
| `parts` | Ordered references in this manifest, including repeats |
| `exclusive_chunks`, `exclusive_bytes` | Distinct chunks that would lose their last owner and the sum of their lengths |
| `invalidations`, `action_bytes` | Affected action results and their total encoded length |
| `reclaimable_bytes` | Expected segment truncation, including any unpublished tail and gaps above the last surviving chunk |

An interior chunk can be exclusive yet free no space at the end of the segment. Action bytes count toward the logical quota. Removing them need not shrink the index file. Preview never authorizes a later mutation. Eviction repeats the audit under exclusive ownership.

Eviction removes one blob and every action that references it through an output file, stdout or stderr. An absent digest, including the implicit empty object, changes nothing. The printed byte count covers segment truncation only. A deleted object may free no physical bytes if another object shares all its chunks or a later extent remains live.

The trim command audits the index and removes only an unpublished suffix. Run it after an interrupted eviction or failed append, with the writer stopped. Reopen after an error and inspect both files before retrying. Never truncate an index or segment manually.

## Ordering and limits

Under the exclusive segment lock, reconstruct each indexed object from freshly verified chunks. Check its full digest and CDC boundaries, reconcile quotas, check ownership and non-overlapping extents and verify action checksums. Eviction also decodes action dependencies and verifies their presence and size. Unknown tables cause refusal. Remove the victim, its exclusive locations and dependent actions in a single Immediate redb transaction with two-phase commit. Only after success shorten the payload to the highest retained end and sync the file. An interrupted trim may leave extra bytes charged to the quota. The next trim recomputes its target independently.

The audit counts every manifest reference in one temporary ordered map keyed by the chunk’s 64-bit end offset. Each value includes the digest and length so the physical ordering also carries the verified chunk identity. Each digest must resolve through the chunk table. The audit checks reachability, nonempty chunks and non-overlapping ranges before relying on unique ends. A separate sorted range vector still supplies the compaction plan.

For a victim, group its at most 1,024 references by end. Remove a chunk only when the victim accounts for every occurrence. Walk the ends from highest to lowest to find the last surviving byte range, skipping holes and removed chunks. Rebuilding this map offline avoids persistent reference updates on admission. It still requires a full audit.

The audit caps parts plus action rows at 262,144. Eviction additionally bounds the total number of distinct dependencies counted separately within each action to 262,144. Larger graphs can be valid for serving and still exceed this maintenance budget. Refusal leaves the data in place. A full audit can read up to 64 GiB of logical chunks at the reference cap. Runtime is unsuitable for the foreground upload path.

An append-only layout strands interior gaps. The bounded compaction command below handles some of these gaps. The owner can now opt into bounded replacement. Disk exhaustion and device failure qualification remain open.

## Live ownership inspection

Set `FORGE_TRACK_OWNERS=1` with `FORGE_INVENTORY_PORT` to inspect the current CAS index. The default is off. Startup requires `FORGE_MAX_PARTS` at most 262,144. It runs the full storage audit before listening, including payload reads, CDC verification and action checksums. This can read up to 64 GiB of logical blob data at the part limit. The server also decodes action dependencies and checks that each nonempty output is present at its declared size. Allow memory for the audit, one count per distinct chunk and the reverse action index.

`GET /api/ownership?hash=<lowercase SHA-256>` reports the latest committed state under the store read lock, independently of any paginated inventory snapshot. It reads one manifest of at most 1,024 references and its chunk metadata. Only one query can run at once, including work still running after a disconnect.

| Field | Meaning |
| --- | --- |
| `parts` | Ordered references including repeats |
| `exclusiveChunks` | Distinct chunks referenced only by this blob |
| `exclusiveBytes` | Sum of those chunk lengths, counting each once |
| `dependentActions` | Distinct action keys directly referencing this blob as a file, stdout or stderr |

Malformed hashes return 400. Missing manifests, including the implicit empty object, return 404. A disabled or invalidated map returns 501. Contention returns 503. A successful lookup cannot establish payload health or how much space truncation would recover. Use the offline preview for eviction decisions.

Retain the audit's map from verified chunk end to digest, length and reference count. A count alone cannot identify an extent. Matching bytes at an inconsistent offset must never confer ownership of a different chunk. Require the audited identity when inspecting a manifest, staging a new reference to an existing chunk or planning removal. The extra 32-byte digest and four-byte length cost at most 9 MiB of additional field data for 262,144 distinct chunks, excluding map overhead, padding and temporary vectors. A persistent counter would require a format migration or fencing older writers. Rebuilding costs startup time but keeps disk compatibility. New admissions stage one end, digest and length per newly published reference and update the map only after commit. Duplicate uploads and rejected items add nothing. An ambiguous tracked commit or offline eviction invalidates tracking until rebuilt. Reads never update the map.

### Direct action dependencies

With tracking enabled, each nonempty output maps to the action keys that use it. An action key includes both hash and declared size. Several files or logs in the same action can share an output. Only the first occurrence costs an entry. Sharing internal chunks with an output does not create a dependency.

One ordered set stores (output, action) pairs. A separate count per output bounds fanout checks without scanning all dependents. This avoids allocating a tree per output when most have a single owner. The capacity test independently recounts the pairs after replacements and rejected updates.

Allow at most 4,098 output references per action, 4,096 distinct actions for one output and 262,144 unique associations across the store. Replacements pay for the resulting set after removing old references. Exceeding these tracking limits prevents tracked startup or rejects the action update with `RESOURCE_EXHAUSTED`. Running without tracking keeps the usual cache limits. A successful replacement changes the action and its reverse references under the same exclusive lock. The service still verifies dependencies when serving an action.

## Reclaiming a selected tail in an open store

The Rust library offers `Store::evict_tail(key, min_bytes)` under exclusive writer ownership. It requires a full startup audit with a trusted action decoder, a private index and all subsequent mutations through the same store. The server exposes no deletion endpoint and never invokes this method during admission.

The caller must request a positive minimum. Missing victims, current direct action dependencies, an unpublished suffix or insufficient truncatable space yield no eviction. Recheck the victim’s bytes, digest and chunk boundaries before deletion. One operation verifies at most 16 MiB and visits at most 1,024 references from one manifest. The ordered end map lets the planner find the highest surviving end even across gaps. Only removing the final owner of the highest chunk can shorten the segment. Choosing the newest blob automatically could repeatedly evict useful new data, so victim selection remains a separate decision.

Publish removals with the same two-phase commit as offline eviction. Decrement counts for every occurrence, including repeats. Restore tracking and report reclaimed bytes only after truncation and synchronization succeed. A trim error can leave the victim absent with a charged suffix. Reopen and audit before continuing. The operation never uses a saved inventory page as authority. Existing pinned metadata pages retain their original revision.

## Verification

Run the Rust service tests and see [offline action eviction](../OWNER_CAPACITY_TESTS.md#offline-action-eviction) for the focused wire command. The ownership test covers all 3,125 five-position layouts of holes, retained chunks, single or repeated victim references and repeated shared references. The wire test checks preview and eviction under exclusive ownership, a shared chunk, three dependent actions and one unrelated action. It reopens the store after preview and compares predicted with actual truncation, including a six-byte unpublished suffix. Re-uploading the victim must never restore invalidated actions.

Run `cargo test --locked --manifest-path native/service/Cargo.toml reuse` on Linux. The ByteStream handler test pauses after one frame, replaces the entire 512 KiB payload under the write lock and checks fresh requests, cancellation, transfer permits and every remaining byte of the old response. The store test coordinates two readers across sixteen replacements of the same 4 KiB extent at the tail and in the interior. Each racing lookup must return its original bytes or a miss. Both tests reopen and audit the final state. These tests invoke eviction directly and do not measure network backpressure or writer latency.

## Bounded offline compaction

Use `forge-service maintenance compact DIR` with the same safeguards as eviction. Use storage where writing whole free 4 KiB regions cannot damage neighboring live data. This pass assumes a stable, private, authoritative store, working file locks and durable sync. It does not run on GET or ordinary admissions.

After an audit, consider at most the first 64 whole-block gaps in the original layout and up to 64 chunks from the tail. Stop at the first chunk that cannot fit, or after a total of 4 MiB of movement. Keep even the padded target extents strictly below all sources. Reusing sources within the same transaction would expose the previous layout to corruption if the index commit failed. Sync the copies and verify their digests before committing new offsets, then trim. Relocation keeps manifests and action dependencies unchanged. A full rewrite would require an additional live-set-sized reserve.

The command reports payload bytes copied and segment bytes reclaimed. These counters exclude filesystem metadata and device amplification. Small or fragmented gaps can prevent progress. A zero-move pass leaves the file unchanged. If interrupted, reopen and run `maintenance trim DIR` to remove an unpublished suffix before attempting further compaction.

The Rust tests check a seeded bitmap model over 512 layouts, unaligned chunk lengths, damaged abandoned copies, repeated chunks, idempotence and admission after reclamation. Checkpoint tests cover either side of publication. Separate [index sync tests](../VERIFICATION.md#index-sync-failures) exercise errors during publication and verify the recovered offsets before any trim. Power failure and torn writes remain unqualified.

## Direct gap reuse

Compacting a live chunk out of the way costs an extra payload write. For an already free interval, the Rust library offers `Store::put_reusing_gap`. The service and ordinary puts retain their existing admission policy. Use the same private store, exclusive writer and 4 KiB block isolation requirements as compaction.

The ownership audit records the largest whole-block gap below the committed end, breaking ties by lowest offset. A single interval keeps memory constant beyond the existing audit and avoids a persistent free list. Smaller gaps can remain stranded. An append still takes priority. A single upload can fall back to this interval only with no unpublished suffix. Collect distinct missing chunks in first occurrence order. If the entire set cannot append, place it together in the gap or reject the upload. Splitting between the tail and a gap would require two writes with different recovery rules. Limit gap placement to 64 missing chunks totaling at most 4 MiB, the same budget as one append group. Existing verified chunks and repeated references need no new payload.

Pack new chunks contiguously and round the aggregate reservation up to whole 4 KiB blocks. Write and index the exact payload length. This keeps adjacent live data out of every touched block at the cost of up to 4,095 stranded bytes per placement. A fresh audit rounds the free extent inward, preserving this isolation after restart. Object and reference quotas still apply.

Write from the low end of the gap, sync once and verify each destination before publishing all locations and the manifest together. Chunks in this transaction may share a block. Subsequent gap placements cannot touch that block while any of its bytes are live. The committed end stays fixed. Increase indexed bytes and advance the cursor only on successful commit. A failed payload operation blocks writes. An uncertain commit disables further index use. Reopen and audit to recover the authoritative free space. Invalidate the cursor on tail eviction so a later append cannot overlap a stale allocation. Inventory snapshots refer to metadata only.

The [three-block experiment](../VERIFICATION.md#direct-gap-reuse) compares segment writes against compaction and checks action survival. The result leaves the value of this policy on fragmented workloads open.

## Reclaiming an interior span in an open store

Use `Store::evict_for_gap(key, min_bytes)` under the same ownership and action tracking requirements as [tail reclamation](#reclaiming-a-selected-tail-in-an-open-store). Request 1 byte through 4 MiB. The library refuses to remove a victim if the tracked gap already suffices, the victim has direct action dependencies, the committed end would change, or the new span is too small. An unpublished suffix also prevents removal. Callers should first try ordinary placement and distinguish byte pressure from object or reference exhaustion.

The startup audit proves live extents are disjoint. Recheck the victim against its bytes, digest and canonical chunk boundaries. Use ordered end counts to exclude chunks with surviving owners. Sort the remaining locations by physical offset and count repeated references once for placement. Join adjacent extents before rounding inward to whole 4 KiB blocks. Select the largest result, preferring the lower offset on ties. Planning reads at most one 16 MiB object and sorts at most 1,024 references. It never enumerates other manifests or moves live data.

Commit the same two-phase removal as tail eviction without truncation. Clear volatile ownership before attempting publication. Only after success install the new interval, subtract all removed references and restore accounting. A lost acknowledgement requires reopening and rebuilding ownership before reuse. Both possible revisions still have their original segment bytes.

The return value is usable span length, which can exceed the 4 MiB limit on one placement. Keep the writer lock through a subsequent `put_reusing_gap`. Recompute missing chunks because the victim may have been their last owner. A failed or interrupted refill can leave the victim absent. Never promise an atomic swap. We retain a single gap to bound memory. Smaller spans, including a previous cursor, can remain stranded until audit. A full free list would require additional consistency checks after every mutation. Automatic selection requires [explicit owner configuration](#opt-in-owner-retention).

## Bounded replacement

Use `Store::put_with_reclamation` when an exclusive library caller can nominate expendable blobs. Try ordinary append and the existing audited gap first. Only an item-level capacity refusal permits planning. Propagate filesystem failures, including lack of disk space. Require complete ownership with a trusted direct action decoder before considering removal. Refuse replacement above 4 MiB of logical input, above 64 distinct missing chunks or for metadata pressure alone.

Recheck incoming shared chunks against the tracked extents and their bytes even when the original put stopped at the object quota. For each of at most four candidate keys, charge every ordered reference and add back each incoming chunk that would lose its last owner. Skip absent or action-dependent objects. Require one removal to cover the entire missing set in a newly released tail or a contiguous whole-block interior span. Ignore spare tail capacity in this calculation. This can reject a viable placement but avoids combining releases. A single removal always returns one object slot. Check the projected part budget separately.

The caller controls candidate order and the cost of producing each key. The library verifies up to four 16 MiB victims serially under exclusive access. The incoming plan is bounded by 256 parts at the minimum chunk size. The store recomputes placement after removal, trading an extra verification pass for one publication path. Stop after one eviction, even on a refill error. `Full` removes nothing. A commit error can leave the victim absent and the replacement either complete or absent. Reopen and audit before retrying.

The [tracked replay](../VERIFICATION.md#tracked-retention-v3) shows the cost of protecting all direct dependencies and retaining only one free interval. Neither queue policy recovered the hit count of the offline replay. Keep victim selection disabled by default until fragmented placement and writer stalls are measured together.

## Joining adjacent free blocks

`Store::put_with_coalescing` uses the same bounded replacement protocol with one change to interior planning. Consider the union of the remembered cursor and whole blocks newly released by the selected victim. Extend either end only on exact adjacency. This can connect two exclusive runs of one victim through a known empty interval. Choose the largest continuous interval, preferring the lowest offset. A previously sufficient cursor would already have satisfied the original put or ruled out eviction for metadata pressure alone.

Round each new run inward before testing adjacency. Never infer that intervening bytes are free, even when the total release is sufficient. This keeps partly used boundary blocks isolated. A tail release still clears the cursor. A successful interior removal installs just one interval after commit. Reopening reconstructs free space from the surviving index. The old cursor and all volatile owner state are invalid after an ambiguous commit.

This needs constant extra state during planning and no additional reads or index records. [Replay v4](../VERIFICATION.md#joined-retention-v4) improved retention on one trace with the same four-candidate budget. Keep the original strict policy as a control. More cursors would complicate state updates and recovery. Revisit that option if varied traces show significant remaining fragmentation.

## Volatile victim selection

`Store::into_retaining` consumes the store, verifies ownership with the supplied trusted action decoder and builds a cold queue in digest order. The returned library wrapper owns all mutations. A shared reference permits inspection without changing popularity. New nonempty objects join at the back once. Empty objects are implicit. Duplicate puts, presence checks and failed reads leave the queue unchanged. A restart intentionally forgets both insertion order and popularity.

Choose FIFO or second chance. Only the second policy marks a verified nonempty hit through `RetainingStore::get`. A relaxed atomic flag suffices because it has no role in payload publication. Concurrent readers set the same bit. Exclusive access serializes queue changes and clears bits. No hit writes recency metadata or refreshes payload. Protect direct actions independently of popularity.

On pressure inspect at most eight queue entries. Move each visited object to the back cold. Offer at most four cold candidates, capped by the initial resident count, to the [coalescing planner](#joining-adjacent-free-blocks). Requeue refused candidates cold. An unsuccessful scan may advance the queue and clear flags without touching the index. An error after offering a candidate can leave membership uncertain. Refuse further mutations until reopening.

A digest map provides ordered lookup in logarithmic time. Preallocate the queue to the smaller of the object and part quotas. Ownership tracking caps the latter at 262,144. At that ceiling the queue holds up to 8 MiB of keys and the map up to another 8 MiB of keys plus atomic flags, tree nodes and allocation overhead. These are field counts. Measure actual process memory and writer delay before enabling this by default. A full clock sweep could visit every resident under a write lock. The fixed scan budget instead accepts occasional bypasses even with evictable objects available.

## Opt-in owner retention

Set `FORGE_RETENTION=fifo` or `FORGE_RETENTION=second-chance` on a trusted storage owner to enable replacement. Unset or `off` preserves rejection at capacity. Reject other values before opening the store. A frontend rejects this owner-only variable. No public delete method, persistent format change or migration is needed.

Enabling either policy requires the full ownership and action audit before listening. It works without an inventory port. If inventory is enabled the owner can also answer live ownership queries. The existing limits on parts, action fanout and unique associations apply. An action can never be evicted by this policy. Protect every direct output until the action is replaced. A cache dominated by pinned outputs or action bytes can still fill permanently.

The owner uses one exclusive writer for initial admission, victim selection, removal and refill. A successful batch or ByteStream read through the retaining owner earns one second chance in that mode, including a range read that verified the whole blob. Inventory, presence checks, duplicate writes and action validation do not set flags. Readers already serving verified buffers can finish after removal. A later read checks current membership.

ByteStream tries one bounded replacement after a logical capacity refusal. Batch updates first use the existing grouped commit. Retry only the first per-item capacity refusal, including when several queued callers share one flush. Protect all successful nonempty keys in that flush, even a later duplicate. Store up to 4,096 protected keys temporarily. A protected skip consumes one of eight inspections without clearing the popularity flag. Only one victim can leave per flush. This deliberately leaves other misses for callers to handle. A single replacement remains limited to 4 MiB and 64 distinct missing chunks. Never initiate eviction on a filesystem error.

A successful CAS update gives no lease against later eviction. A client publishing an action after uploading its outputs can encounter a missing output and must restore it. A cancelled response can hide already committed work. The initial grouped commit can survive a failed retry, and removal can survive a failed refill. Check current results before retrying. On uncertain index publication or a failed replacement that fences the queue the owner exits. Reopen under supervision to reconstruct membership. Repair damaged volumes separately.

This is experimental. Protecting outputs avoids cascading invalidations at the cost of stranded capacity. Measure writer stalls with mixed traffic and action-heavy traces before considering a change to the default.

## Measuring replacement under load

When retention is enabled, record one outcome per item in a completed CAS put or batch flush. Use the final decision after any retry. A flush that returns an outer error contributes no counters, even if an earlier phase committed. These totals describe successful calls to the storage API including item refusals. They cannot reconcile durable bytes, failed publications or client acknowledgements. Action updates and requests rejected before storage are excluded.

Accumulate a fixed eight-counter delta locally. Publish once under a short mutex, without holding it across I/O or formatting. Inventory can copy the counters without acquiring the store lock. The monitor retains no store handle or client identifiers. This makes the eight counters mutually consistent within a scrape even under write load. They reset on process restart.

With both retention and the loopback inventory server enabled, scrape `/metrics` for the following additional series.

| Series | Meaning |
| --- | --- |
| `forge_cache_retention_items_total` | Outcome label `stored` includes duplicate, empty and ordinary gap admissions. `tail` and `gap` mean one removal followed by successful placement. `full` counts logical refusals and `invalid` counts other per-item batch errors. |
| `forge_cache_retention_inspections_total` | Every queue entry considered, including in-flush protections. |
| `forge_cache_retention_candidates_total` | Cold candidates offered to the planner, including action-pinned objects it refuses. |
| `forge_cache_retention_rotations_total` | Entries moved to the back after a verified read earned a second chance. |

Subtract candidates and rotations from inspections to count skips for same-flush successes. [Service churn v1](../VERIFICATION.md#service-churn-v1) exercises the pinned-object case while the grouped wire test exercises a protected skip.

## Concurrent upload pressure

Combining unrelated queued uploads saves commits when appending. At capacity it can turn four independent opportunities to replace a resident into one. Waiting for a replacement or refusal before limiting groups let the [first wave behind readers](../VERIFICATION.md#mixed-load-v1) share a retry. This happened even with a completely full segment.

From the first flush, keep the first waiting request whole and cap optional grouping of singleton uploads at the smaller of 3 MiB and remaining append bytes. Under the writer lock subtract the current segment length and live encoded action bytes from the configured byte limit, flooring at zero. Use the audited action byte count on open. Replace the count only after the transaction recording a new or updated action commits. A failed commit drops ownership state and the hint falls back to zero. Tracked eviction preserves every action and its charge. The default owner keeps its existing grouping rules.

The estimate never authorizes an admission. The store still validates capacity in the transaction. Deduplication and gaps can make separate turns unnecessary, and metadata quotas can still reject a request. Client batches retain their single retry and all sibling protections. Expanding retries inside a flush would increase worst-case work under one lock. Separate turns can increase wait time and commit count, as seen in the [four-writer experiment](../VERIFICATION.md#concurrent-retention-pressure-v1).

### Reusing a singleton refusal

A one-item flush with an item-level capacity refusal published nothing. Under the same exclusive borrow, when ownership tracking has no gap to try, go directly to replacement planning. This avoids a second identical append transaction, digest check and scan. Keep the full demand scan because append admission can stop before a corrupt shared chunk. Recheck the selected victim and refill as before, including both durable commits. A filesystem error still fails the entire operation. An error with a pending victim still fences writes until reopen.

Keep ordinary admission for direct writes, for a remembered gap and after any multi-item flush. A sibling can have published chunks or consumed capacity. The differential test adds an empty successful sibling to force the grouped path without changing queue membership, protections or storage charges. It checks the same counters after subtracting that sibling, exact segment layout, reopened reads, late corruption and failures at both publication boundaries.
