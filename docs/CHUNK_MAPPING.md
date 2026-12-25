# REAPI chunk mapping

Set `FORGE_CHUNK_MAPPING=1` on a direct loopback owner with a fresh, separate
directory. The default is off. The mapping profile uses `payload.v1.seg`,
`index.mapping.v1.redb`, and a persistent mapping identity in the index.
Keep the flag and original quotas when reopening that directory, and set
`FORGE_REQUIRE_EXISTING_STORE=1` to require the existing files and identity.
Ordinary, large-blob and mapping formats reject each other's volumes.
Leave `FORGE_DIRECTORY_OUTPUTS` off. A combined Tree and mapping owner
would need both format markers and recovery checks on the same index.
Startup rejects the combination before opening or creating any files.

The mapping owner cannot enroll in a cluster. Forwarding frontends clear both
capability bits and offer ordinary CAS and ByteStream operations. The mapping
profile requires retention, ownership tracking, prefill, local replica
verification and large-blob staging to be disabled. Guest-owner and
replacement modes cannot enable it. See [owner settings](NATIVE_CONFIG.md#owner-only-settings).

## Protocol and storage behavior

`GetCapabilities` advertises REAPI 2.13 as both the low and high version and
sets `split_blob_support` and `splice_blob_support`. Check the version and the
corresponding bit before using either mapping RPC. The deprecated unary
`SplitBlob` and `SpliceBlob` RPCs are unsupported. Both current methods require
the default instance and explicit SHA-256.

- **Download with `GetChunkMapping`.** The owner verifies the existing parent,
  publishes any missing chunk aliases, and streams its ordered Forge CDC
  chunk digests in pages of up to 128. Repeated positions stay in order.
  The reported algorithm is `UNKNOWN` and the owner advertises no named
  chunking parameters. Fetch missing aliases with ordinary CAS reads.
- **Upload with `RegisterChunkMapping`.** Upload the distinct missing source
  blobs first, then stream their digests in reconstruction order. The first
  frame supplies the instance, parent digest, digest function and `UNKNOWN`
  chunking function. Later frames contribute only their digest lists. Empty
  frames and repeated digest positions count against the limits. After clean
  EOF, the owner verifies the exact concatenated length and SHA-256 before
  publication. Source cuts may be arbitrary. The owner stores
  a canonical Forge CDC manifest and can reuse verified extents or append
  newly cut extents. A verified retry of the same mapping succeeds.

Both methods support parents up to 16 MiB. Registration accepts up to 128
messages and 4,096 digest occurrences, with at most 128 digests and 16 KiB of
protobuf per frame. The mapping decoder applies its frame limits before
allocating decoded digests. The owner acquires a shared transfer slot before
reading the registration stream. The queue wait is bounded at two seconds,
and the registration deadline is 30 seconds. A cancelled or incomplete
stream before EOF cannot start publication. If the response is lost after
publication starts, verify the parent by reading it or retry the same recipe.

A missing parent or source returns `NOT_FOUND`. Invalid headers, unsupported
algorithms, inconsistent sizes and a reconstructed digest mismatch return
`INVALID_ARGUMENT`. Frame, occurrence, admission and disk quota refusals
return `RESOURCE_EXHAUSTED`. Corrupt stored data can return `DATA_LOSS`.
An uncertain index commit can require owner restart.

Each new distinct alias charges one object and one part, while alias
publication reuses the existing payload extents. Registration charges the
new parent and its canonical parts. These operations can write and sync index
metadata even when they append zero payload bytes. By default, the owner
allows 65,536 objects and 262,144 parts through `FORGE_MAX_OBJECTS` and
`FORGE_MAX_PARTS`. `FORGE_MAX_BYTES` also applies to new payload extents.

## Recover space after an interrupted upload

A failed publication can leave synced payload bytes beyond the last committed
extent. The owner charges those bytes against the storage quota on restart.
Stop the mapping owner and keep its original quota settings. Set `DIR` to
the existing mapping volume and run the following command.

```sh
FORGE_CHUNK_MAPPING=1 forge-service maintenance trim "$DIR"
```

The command reports `reclaimed_bytes`. It trims the unpublished tail while
preserving committed objects. A second trim reports zero. Restart with
`FORGE_CHUNK_MAPPING=1 FORGE_REQUIRE_EXISTING_STORE=1` and retry the upload.
If the quota is still full, check committed usage before making space.

The same flag selects mapping volumes for `maintenance preview`, `evict`
and `compact`. Preview the exact digest before eviction. A parent and its
aliases can share extents, so evicting one may release no payload space.
Eviction invalidates dependent actions. Compaction can recover gaps between
live extents. All four commands require the owner to be stopped and the
selected format to exist. They never convert a volume or create a new one.

## Paired upload and strict reopen

Use the repository root in each terminal, with the optional owner profiles
disabled. Build the service and the two tools on Linux with the locked
dependencies already available.

```sh
cargo build --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service --example chunk_upload --example chunk-check
trial=$(mktemp -d /tmp/forge-chunk-upload.XXXXXXXX)
mkdir "$trial/control" "$trial/mapping"
printf '%s\n' "$trial"
```

In each owner terminal, run `read -r trial` and paste the printed directory.
Set the same quotas in both owner terminals, including on restart.

```sh
export FORGE_MAX_BYTES=33554432 FORGE_MAX_OBJECTS=1024 FORGE_MAX_PARTS=4096
```

Start the control in terminal A and the mapping owner in terminal B.

```sh
# Terminal A
FORGE_CHUNK_MAPPING=0 FORGE_REQUIRE_EXISTING_STORE=0 \
  native/service/target/debug/forge-service "$trial/control" 19011
```

```sh
# Terminal B
FORGE_CHUNK_MAPPING=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  native/service/target/debug/forge-service "$trial/mapping" 19012
```

Wait for both listening addresses. In the terminal that created the trial,
run the client and check its single-line receipt.

```sh
shape=interior-insert
native/service/target/debug/examples/chunk_upload 19011 19012 "$shape" \
  > "$trial/fresh.json" &&
  native/service/target/debug/examples/chunk-check upload "$trial/fresh.json"
```

The driver checks that both stores are cold for the fixture and uploads the
same complete 8 MiB base to each owner. The control uploads the entire edited
blob. The mapping arm gets the seed aliases, checks which edit chunks are
absent, uploads those chunks, then registers the edit. The client reads both
complete parents from both owners and checks their exact bytes and SHA-256.
Use a fresh pair of directories for each run. `interior-insert` inserts
38 bytes at offset 4,093, `sparse-edit` flips four bytes in place, and
`inserted-prefix` inserts the same 38 bytes at offset zero. Each shape has
its own deterministic base.

Stop both foreground owners with Ctrl+C. Wait for both commands to exit.
Start them on the same ports and original directories in their respective
terminals with strict reopen enabled.

```sh
# Terminal A
FORGE_CHUNK_MAPPING=0 FORGE_REQUIRE_EXISTING_STORE=1 \
  native/service/target/debug/forge-service "$trial/control" 19011
```

```sh
# Terminal B
FORGE_CHUNK_MAPPING=1 FORGE_REQUIRE_EXISTING_STORE=1 \
  native/service/target/debug/forge-service "$trial/mapping" 19012
```

After both owners announce their addresses, repeat verification without any
uploads or mapping calls.

```sh
native/service/target/debug/examples/chunk_upload --verify-only 19011 19012 "$shape"
```

Expect `workload=chunk-upload-reopen-v1` and `verified_parent_copies=4` in
the JSON, covering both parents on each owner. The offline checker applies
to the fresh receipt and independently checks the corpus and request-byte
arithmetic.

## Recorded upload receipts

One ARM64 Linux guest on one host ran each shape on a fresh pair of ext4
stores. The trial killed both owners after the fresh readback, then strictly
reopened the original stores and verified four parent copies for each shape.
The table reports its `chunk-upload-v1` fresh receipts.

| Shape | Base/edit chunk positions | Missing chunks | Uploaded chunk payload bytes | Reused edit payload bytes | Edit request gRPC record bytes, control | Edit request gRPC record bytes, mapping |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Interior insert | 103 / 103 | 1 | 69,703 | 8,318,943 | 8,390,520 | 84,839 |
| Sparse edit | 99 / 99 | 4 | 333,444 | 8,055,164 | 8,390,470 | 348,370 |
| Inserted prefix | 102 / 102 | 1 | 112,337 | 8,276,309 | 8,390,520 | 127,331 |

The full cold seed sent 8,388,608 payload bytes and 8,390,470 request gRPC
record bytes per owner in every shape. The edit column includes the control
upload or the mapping arm's edit presence, missing-chunk upload and
registration requests. It counts uncompressed protobuf and five bytes per
gRPC message. It already includes uploaded payload. Preflight, seed uploads,
seed alias requests, readbacks, response bytes, HTTP/2 framing and
retransmissions are outside the edit totals.

Both owners' apparent payload segment lengths matched before and after reopen
for each shape. They were 8,458,311 bytes for interior insert, 8,722,052 for
sparse edit, and 8,500,945 for inserted prefix. These file lengths cover the
payload extents. The trial did not collect index cost, allocated file blocks,
filesystem or device writes, or throughput. It used a direct synthetic REAPI
client and establishes no stock Bazel behavior.

## Separate download exercise

Start a fresh mapping owner on port 19000 from the repository root.

```sh
download=$(mktemp -d /tmp/forge-chunk-download.XXXXXXXX)
FORGE_CHUNK_MAPPING=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  native/service/target/debug/forge-service "$download" 19000
```

Run the `chunk-reuse` example in a second terminal. The default shape is
interior insertion, selected by omitting the shape argument.

```sh
cargo run --locked --offline --manifest-path native/service/Cargo.toml \
  --example chunk-reuse -- 19000 sparse-edit --serial
```

Repeat with a fresh store for each shape and mode. The driver uploads both
complete blobs, fetches both maps, then reconstructs the edit from retained
base chunks and newly fetched chunks. Use `--parallel` for up to four
concurrent chunk reads. See the [transfer exercise](../native/service/examples/chunk-reuse/README.md#compare-chunk-transfer-overhead)
for the wire receipts and batch-read variant.

A preliminary download receipt predating the dedicated format recorded the
following values.

| Variant | Map chunks A/B | Each map response protobuf / gRPC record bytes | B missing chunk reads / payload bytes | B reused bytes |
| --- | ---: | ---: | ---: | ---: |
| Interior insert | 103 / 103 | 7,416 / 7,421 | 1 / 69,703 | 8,318,943 |
| Sparse edit | 99 / 99 | 7,128 / 7,133 | 4 / 333,444 | 8,055,164 |
| Inserted prefix | 102 / 102 | 7,344 / 7,349 | 1 / 112,337 | 8,276,309 |

Each mapping request protobuf was 75 bytes. These encoded mapping and
chunk payload totals measure download reuse after two full uploads. The
historical receipt predates the current volume and identity checks.
