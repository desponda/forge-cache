# Architecture

The HTTP prototype is on the initial main branch. [PR #3](https://github.com/desponda/forge-cache/pull/3) adds the gRPC adapter and Linux integration fixture. Check the checkout for actual capabilities. This diagram describes the combined reference implementation.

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

The prototype buffers objects and uses synchronous SQLite on a single host. It trusts local clients. Keep listeners on loopback. No authentication, tenant isolation or execution sandbox is implied. Filesystem allocation, journal growth and SSD internals remain separate from the logical quota. Test native storage designs behind the same observable contract.
