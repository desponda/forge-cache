# Architecture

The diagram describes the current single-host service. See [production requirements](PRODUCTION.md) for the proposed shard layout, replication rules, operations and release gates.

```mermaid
flowchart TD
  B[Bazel] --> H[HTTP CAS and AC]
  B --> R[REAPI v2 cache and ByteStream]
  H --> S[Store]
  R --> S
  S --> M[Object manifest and ordered parts]
  M --> C[Shared SHA-256 chunks]
  M --> I[Committed inventory snapshot]
  C --> I
  I --> D[Dashboard]
```

## Boundaries and invariants

| Boundary | Responsibility |
| --- | --- |
| Protocol | Validate instance, digest, size and request limits. Expose only supported capabilities. Keep whole-object SHA-256 identities stable across internal chunking changes. |
| Storage | Map immutable CAS keys and replaceable AC keys to manifests. An AC lookup key describes an action. Its value has a separate content digest. |
| Chunking | Internal Gear-based CDC with 16 KiB minimum and 256 KiB maximum except tails. Preserve order and repeated references. This does not imply REAPI wire chunk support. |
| SQLite | Publish manifest, new chunks, orphan cleanup and revision in a single transaction. Rollback must preserve the last committed view. |
| Inventory | Read one snapshot. Distinguish current unique payload, repeated logical bytes, cumulative inserts and file allocation. HTTP alone cannot reveal every path or repository. |

A read resolves the manifest, reconstructs bytes in sequence and verifies the whole hash. Missing or corrupt data must never become a successful wrong result. A hit may update volatile policy state. It must not move the payload to extend its lifetime.

## Proposed quota path for M1

Validate and split incoming data, account for distinct new chunks, then choose victims using bounded in-memory history. Reclaim only chunks with no remaining owners after the proposed mutation. Two victims may jointly free a chunk even when neither individually owns it exclusively. Recheck the live total before committing. Abort when the write cannot fit. Keep failed admission invisible.

A CAS eviction can strand an action result. Invalidate affected results atomically or validate the full output closure before serving a hit. HTTP AC values can be opaque. Document any conservative invalidation and include its cost in the replay.

## Deployment boundary

The current server buffers objects and uses synchronous SQLite on a single host. It trusts local clients. Keep listeners on loopback. No authentication, tenant isolation or execution sandbox is implied. Filesystem allocation, journal growth and SSD internals remain separate from the logical quota. Test native storage designs behind the same observable contract.

## Experimental Linux segments

The Rust [segment](../native/src/segment.rs) holds raw immutable CDC chunks in a private local directory. The Node server remains independent. Each segment has a byte cap and an exclusive advisory file lock. Callers must prevent replacement of the file or its parent. Both creation and reopening recover the file length under lock and sync the file and parent directory. An append returns a location only after positional writes and [data synchronization](https://man7.org/linux/man-pages/man2/fsync.2.html) succeed. Single appends sync immediately. When chunks are already available together, append_batch validates the entire group (up to 64 chunks and 4 MiB), writes them in order and syncs once. The caller gets all locations or an error. Failed groups may leave an unpublished prefix. No implicit queue delays individual writes. Manifest publication still requires a separate transaction after sync.

A segment reader shares the open file and captures the current end. It can verify older ranges concurrently with later appends and holds the segment lock until dropped. Its public read cannot resolve a new location past that boundary. The CAS reader may read a later extent only via a committed manifest and a fresh file-length check. This relies on immutable append-only publication. Reclamation refuses to run while readers exist. Callers must bound reader lifetimes and descriptor counts.

A trusted manifest must supply the segment identity, offset, length and SHA-256. Reads validate bounds and digest. Reopening charges all remaining bytes, including unpublished tails. A failed append blocks further writes on that handle. Before resuming publication after failure, reconcile committed locations against the file. Opening alone cannot detect truncation or recover lost data. The manifest transaction, segment cleaning and automatic recovery remain open work.

On Linux with Rust 1.89 or later run `cargo test --locked` in `native/`. The tests include a partial write under a child process file limit, corruption, competing writers and repeated verified reads. They do not establish power-loss safety.
