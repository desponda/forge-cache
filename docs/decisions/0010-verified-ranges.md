# Authenticate ranges at both storage and routing boundaries

## Decision

A 4 KiB slice of a 16 MiB blob previously required a full 16 MiB owner response to the cluster router. The router could verify the object digest, but received 4,096 bytes for every byte requested. Passing through an arbitrary owner slice would surrender that check. A durable second index of block proofs would add writes and recovery obligations. Use disposable proofs derived from verified bytes at each boundary instead.

## Owner

Resolve all chunk locations from one read transaction while the service holds the storage read lock. Validate the object size, manifest shape, chunk lengths, bounds and total. A single chunk still requires complete verification. For multiple chunks the existing 4,096 volatile slots now bind the object digest, little-endian byte count, ordered digests and ordered lengths. Lengths matter because a forged boundary could otherwise shift the selected range without changing the total.

A cold lookup reads and checks every chunk and the whole digest before caching the proof. A warm lookup reads each overlapping chunk in full and checks its digest before trimming. A warm empty range checks presence and metadata. A fault outside the requested chunks can remain latent until a full read or scrub. A fault in any touched chunk fails the read even outside the returned slice. Missing metadata cannot be skipped. Offsets can change during relocation because every selected extent must still authenticate.

Partial reads use the same transfer and worker limits and count as distinct origins. They neither join nor populate whole-object flights. This trades coalescing for smaller reads. Hot reads may set an in-memory retention bit. They write no persistent proof or recency record.

## Cluster router

On a cold partial read, fetch and authenticate one complete response through successful trailers. For a nonempty slice of an object larger than 64 KiB, record the SHA-256 of each 64 KiB block including a possible short final block. The router has 256 direct-mapped slots and at most 256 hashes per slot, or 2 MiB of hash bytes plus allocation overhead. A transfer can pin one displaced proof, at most 8 KiB of hashes. Work yields every MiB while building or checking blocks.

On a hit for the full digest and size, round the requested interval outwards to block boundaries and clip at EOF. Require exact length, successful trailers and every expected block digest before returning a slice. Retry the same interval from its start on another member. Never splice responses. A collision, restart, whole read, EOF probe or interval covering all blocks uses a complete response. Action validation, maintenance and repair still require whole objects. No wire extension or storage migration is required.

For an aligned 4 KiB request on a warm 16 MiB blob, one successful owner attempt returns 64 KiB of payload. Crossing a block boundary costs up to 128 KiB. These are protocol payload bounds. Count retries, owner chunk over-read, metadata access and actual storage traffic separately. Replica rotation can leave the selected owner cold even on a router hit.
