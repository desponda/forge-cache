# REAPI chunk mapping

`FORGE_CHUNK_MAPPING=1` selects a dedicated direct-owner format for the
experimental REAPI 2.13 `GetChunkMapping` operation. It is unset by default.
Create a new, separate directory for this profile. It uses
`index.mapping.v1.redb` and a persistent mapping-volume identity marker. The
ordinary and mapping index formats reject each other. Keep the option enabled
for this volume's lifetime and for strict reopen; do not convert an existing
standard store or restart a mapping volume with the option disabled.

This profile is not enrollable as a cluster member. A frontend clears the
split/splice capability and does not forward `GetChunkMapping`. The option is
incompatible with tracking, local verification, prefill, replacement mode,
and large-blob staging. The owner binds its normal gRPC listener to IPv4
loopback.

## Protocol and storage behavior

When enabled, `GetCapabilities` advertises a high REAPI version of 2.13 and
`CacheCapabilities.split_blob_support=true`; `splice_blob_support` remains
false. The server returns the ordered SHA-256 digests and lengths for an
existing verified blob, using Forge CDC and labeling the chunking function
`UNKNOWN`. It does not advertise standard FastCDC parameters. The parent must
already exist and be at most 16 MiB. Missing parents return `NOT_FOUND`.

This implements `GetChunkMapping` only. It does not implement
`RegisterChunkMapping` or deprecated `SpliceBlob`, so clients cannot upload
arbitrary chunks and register a new parent through this feature. Check both
the API version and split capability. Do not assume stock Bazel uses this
operation; the exercise below is a direct protocol client, not an application
integration.

Mapping verifies the full parent and publishes missing distinct chunk
digests as ordinary one-part CAS objects. Repeated positions with the same
digest share one alias. Each new distinct alias increments object and part
usage once; existing aliases add no quota. Defaults are 65,536 objects and
262,144 parts (`FORGE_MAX_OBJECTS` and `FORGE_MAX_PARTS`). Publication reuses
committed payload extents and does not increase segment-byte charge
(`FORGE_MAX_BYTES`), but it writes and syncs index metadata. Segment growth
does not report index or physical device writes.

## Direct-client correctness exercise

In a checkout containing the implementation, run the owner with a new,
disposable path:

```sh
FORGE_CHUNK_MAPPING=1 cargo run --locked --offline \
  --manifest-path native/service/Cargo.toml --bin forge-service -- \
  /tmp/forge-chunk-owner 19000
```

Run the deterministic client in a second terminal:

```sh
cargo run --locked --offline \
  --manifest-path native/service/Cargo.toml --example chunk-reuse -- \
  19000 sparse-edit --serial
```

The current example's three edit variants are `interior-insert` (default),
`sparse-edit`, and `inserted-prefix`; chunk reads can use `--serial` or
`--parallel`. Each run uploads both complete 8 MiB-scale blobs, obtains both
maps, reads A's chunks, then reconstructs B from retained A chunks plus B's
missing chunks. It checks reconstructed bytes and SHA-256. It therefore
tests direct-client read reuse after full uploads; it does not show reduced
upload traffic or an application-level build benefit.

A preliminary pre-fence guest receipt records:

| Variant | Map chunks A/B | Each map response protobuf / gRPC record bytes | B missing chunk reads / payload bytes | B reused bytes |
| --- | ---: | ---: | ---: | ---: |
| Interior insert | 103 / 103 | 7,416 / 7,421 | 1 / 69,703 | 8,318,943 |
| Sparse edit | 99 / 99 | 7,128 / 7,133 | 4 / 333,444 | 8,055,164 |
| Inserted prefix | 102 / 102 | 7,344 / 7,349 | 1 / 112,337 | 8,276,309 |

Each mapping request protobuf was 75 bytes. These are separate encoded
mapping and chunk-payload fields, not complete network totals. The example
still uploaded both A and B in full for every variant. The guest receipt
predates the dedicated index and identity fence above; its fresh/reopen rows
do not verify those newer format protections. The receipt is preliminary
correctness evidence, not a throughput benchmark or an application benefit
measurement. Keep it separate from device-write attribution.
