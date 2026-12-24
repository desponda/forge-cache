# 5. Reclaim unused segment tails offline

An immutable segment can be full even after objects lose their last reference. First support explicit eviction with a single offline owner. The operator chooses a SHA-256 digest. No read updates recency, copies payload or initiates eviction. This is a recovery and testing tool. The server still rejects new data when full.

## Operator contract

Stop the server. Use only an authoritative, private store with its original index and segment together. Never use a restored stale index, even if the files appear internally consistent. Keep a backup before destructive maintenance. Set the same capacity environment variables as the server. From a release build on Linux use

    forge-service maintenance evict DIR SHA256
    forge-service maintenance trim DIR

Eviction removes one blob and every action that references it through an output file, stdout or stderr. An absent digest, including the implicit empty object, changes nothing. The printed byte count covers segment truncation only. A deleted object may free no physical bytes if another object shares all its chunks or a later extent remains live.

The trim command audits the index and removes only an unpublished suffix. Run it after an interrupted eviction or failed append, with the writer stopped. Reopen after an error and inspect both files before retrying. Never truncate an index or segment manually.

## Ordering and limits

Under the exclusive segment lock, reconstruct each indexed object from freshly verified chunks. Check its full digest and CDC boundaries, reconcile quotas, check ownership and non-overlapping extents and verify action checksums. Eviction also decodes action dependencies and verifies their presence and size. Unknown tables cause refusal. Remove the victim, its exclusive locations and dependent actions in a single Immediate redb transaction with two-phase commit. Only after success shorten the payload to the highest retained end and sync the file. An interrupted trim may leave extra bytes charged to the quota. The next trim recomputes its target independently.

The audit caps parts plus action rows at 262,144. Eviction additionally bounds the total number of distinct dependencies counted separately within each action to 262,144. Larger graphs can be valid for serving and still exceed this maintenance budget. Refusal leaves the data in place. A full audit can read up to 64 GiB of logical chunks at the reference cap. Runtime is unsuitable for the foreground upload path.

An append-only layout strands interior gaps. Relocating the tail into known free extents needs a separate copy budget, crash ordering and a way to measure the added writes. Automatic eviction, online reclamation, disk exhaustion and device failure tests remain open.

## Verification

Run the Rust service tests and `node scripts/native-evict.mjs native/service/target/debug/forge-service`. The wire test exercises exclusive ownership, repeat eviction, shared data, three dependent actions and one unrelated action. Re-uploading the victim must never restore invalidated actions.
