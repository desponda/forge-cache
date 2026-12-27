# Large objects on a dedicated native owner

The opt-in Linux profile serves trusted clients over loopback, directly or
through a [large-object authority](LARGE_ROUTER.md).
Set [`FORGE_LARGE_BLOBS=1`](NATIVE_CONFIG.md#owner-only-settings) on a
direct standard owner to advertise a maximum CAS blob size of 128 MiB
(134,217,728 bytes). The default profile advertises 16 MiB. Both
profiles enforce a 3 MiB aggregate limit for batch reads and updates.
Transfer larger blobs using ByteStream with identity encoding, a
SHA-256 digest and the default instance.

[Reads during a staged upload](OWNER_READ_CONCURRENCY.md) can use the
previous committed revision. They still authenticate the requested bytes.
[Packed uploads](PACKED_UPLOADS.md) combine verified scratch runs into
bounded segment writes. The paired results distinguish owner calls
from device requests.
The [contention trial](READ_CONTENTION.md) measures delay and missed arrivals.

The direct owner applies an ActionCache limit of **64 MiB total** across distinct file, stdout, stderr and supported
directory dependencies in a result. Repeated references count once.
For example, a 128 MiB CAS artifact can use direct ByteStream transfer,
but the owner refuses an action result that references it. Account for
the combined output size when qualifying builds for remote cache hits.
For a 128 MiB file in an action result use a
[large local authority](LARGE_CLUSTER.md#publish-and-read-action-results)
and three dedicated owners.

Initialize this profile in a fresh, dedicated directory on the intended
filesystem. The filesystem must support anonymous temporary files
(`O_TMPFILE`) and the serving process must be able to reopen them
read-only through `/proc/self/fd`. Startup probes both operations.

```sh
FORGE_LARGE_BLOBS=1 FORGE_REQUIRE_EXISTING_STORE=0 forge-service "$LARGE_STORE_DIR" 9092
```

Keep retention, owner tracking and prefill disabled. Direct requests
already check action dependencies locally. Leave `FORGE_LOCAL_VERIFY`
off unless the owner serves a [local large authority](LARGE_ROUTER.md#opt-in-to-action-dependency-verification)
or a [shared large catalog](NATIVE_CONFIG.md#quorum-lab) with owner-side
verification enabled. Optional loopback inventory exposes occupancy and
manifest metadata. The persisted member ID supports strict reopen and
is advertised separately for pinned large-owner enrollment. Ordinary
cluster enrollment uses the standard owner identity header. Guest owners
and the stock Helm chart use standard volumes. Use the large volume with
the direct-owner recovery procedure or the large-object authority.
For online expansion with large owners, enable `FORGE_LARGE_INVENTORY=1`
on every source and destination owner. Use the
[large-cluster runbook](LARGE_CLUSTER.md#append-a-triple-while-serving)
for three acknowledgements or the [large repair runbook](LARGE_REPAIR.md)
for a two-ack authority. Set the acknowledgement policy on the authority.
Owner storage and staging limits remain the same in both modes.
The [repair cost protocol](LARGE_REPAIR_COST.md) accounts separately for
durable payload, scratch replay and verification traffic.
The standard offline maintenance, repair, scrub, reclaim and growth
tools use standard volumes.
Single-owner frontends advertise a 16 MiB ceiling. Use a direct connection
or the large-object authority for larger transfers.

## Capacity and transfer cost

Budget up to **two 128 MiB anonymous scratch files per owner** on the
same filesystem as the store. A slot covers the scratch reservation,
open file, verification and durable admission. Cancelling an RPC
does not release a slot while a blocking job still owns the file.
A third upload that reaches staging while both slots are occupied is
refused with `RESOURCE_EXHAUSTED`. ByteStream reads and writes share four
active transfer slots and up to 16 queued transfers with a two-second
wait. Uploads are limited to 16,384 messages. Blobs up to 16 MiB use the
buffered upload path.

Size the filesystem for the durable byte quota plus up to 256 MiB of
scratch, index and filesystem overhead, and operating headroom.
`FORGE_MAX_BYTES` charges the payload segment and live action bytes.
Scratch and the redb index are separate filesystem costs.
With a positive `FORGE_MIN_FREE_BYTES`, scratch admission charges the
new declared length and the unwritten bytes already charged to other
staged uploads against sampled free space. Completed scratch writes
reduce that pending charge. A completed frame can briefly count against
both the charge and sampled free space. During durable admission, the
store samples again for the missing segment chunks while the scratch
file is still live. Neither check reserves filesystem blocks. An upload
above 128 MiB is rejected before scratch opens. Byte, object and part
quotas still apply. The owner has a 30-second RPC timeout and a
separate 30-second limit on the prepared ByteStream read response.

For a staged write the owner writes the full input to scratch and
requires the exact length, finish marker and clean end of the request.
It reopens scratch read-only and closes the writable descriptor. A
single scan checks the length and SHA-256 and records chunk boundaries
and digests before taking the store writer lock. Under that lock the
owner resolves the plan against the current index, verifies reused
stored chunks, and rereads and checks only missing chunks from scratch.
It writes missing chunks in groups of up to 4 MiB and 64 chunks, then
syncs the entire appended extent once. It commits the redb index before
acknowledging. A fully unique payload incurs
a full scratch write, a full preparation read, and another read and
write for segment admission. Deduplication reduces segment writes and
scratch replay. These counts describe file operations. Page cache,
filesystem overhead and the device determine physical I/O.

### Exact repeats

On an append-only large owner, a ByteStream write above 16 MiB through
128 MiB can skip scratch when the local index already contains the
digest at that length. A nonblocking lookup chooses the path. A miss
or busy store uses normal staging. The repeat occupies one of the same
two slots through stream verification and the final store check. It adds
no pending scratch charge. Keep capacity for two simultaneous misses.
Buffered uploads, classic owners and router behavior are unchanged.

The owner still
checks every frame, the declared length, finish and clean EOF, and
computes the full object digest and canonical CDC description from the
incoming bytes. Under the normal write guard, it compares the resulting
manifest with current state, freshly verifies the stored chunks, and
checks the segment tail. Any mismatch or failed check is an error. It
does not fall back to scratch after stream intake. A successful proof
does not create a scratch file or append payload bytes. The complete
request still crosses the connection and is hashed and chunked. Skipping
scratch can reduce guest disk operations when the filesystem writes dirty pages
before the upload completes. See the [paired trials](REPEAT_UPLOAD_COST.md)
for the effect of writeback timing.

The 256 MiB scratch allowance is file space. Upload payload memory uses
message and chunk buffers plus the bounded append group. Plans also
retain per-chunk metadata, and filesystem cache and index memory count
toward host memory use. Large reads authenticate the whole object
before returning bytes, even for a short or empty range. The direct
owner retains up to 128 KiB of requested bytes from that request's
authentication pass. Four active transfers × 128 KiB caps the captured
slice payload at 512 KiB. A scanning worker also has an extent of up
to 256 KiB plus one CDC sentinel byte. Manifest metadata, protocol
buffers, memory allocator overhead and filesystem cache are separate.
The transfer stays charged while a response slice still owns the buffer.
Larger requests stream through verified rereads of intersecting chunks.
Both paths send frames up to 64 KiB.
Whole-object verification affects first-byte latency. Use matched
workloads to measure throughput, tails and resource costs. The
[paired grouped-sync replay](STREAMED_OWNER_COST.md#staged-transaction-group-sync)
covers serial 16 MiB + 37 byte and 128 MiB uploads, with separate range
and process-reopen phases.

### Measure the small-range path

In a disposable Linux guest with cached dependencies, set `TMPDIR` to a
private ext4 directory. Use the same driver for both trusted local owner
binaries, the same unused loopback port and alternating matched runs. For
example, set `FORGE_CONTROL` and `FORGE_CANDIDATE` to their absolute paths,
then run the commands below. To isolate this prototype, use the owner at
`9a619bbc` as the control and the owner at `5a6c16cd` as the candidate.
Build both with the same release settings.

```sh
CARGO_BUILD_JOBS=1 cargo build --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example large-range-cost
driver=native/service/target/release/examples/large-range-cost
"$driver" "$FORGE_CONTROL" 19341 head idle
"$driver" "$FORGE_CANDIDATE" 19341 head idle
"$driver" "$FORGE_CANDIDATE" 19341 tail idle
"$driver" "$FORGE_CONTROL" 19341 tail idle
```

Repeat for `pair` and record the two overlapping calls separately.
Use `head-over` to test 128 KiB plus one byte and `whole` for the
full-download control. Both use the streamed path on both binaries.
The `historical` shape requests 256 KiB plus 37 bytes and exercises the
streamed path. Add `--duplicate-before-read` to both historical commands
to reproduce the earlier upload prelude. Check matching object digest,
offset, length and load in the receipts before comparing headers,
first data, verified completion and process read counters. Strict reopen
resets process state. OS page cache remains uncontrolled.

The receipt's `predicted_direct_owner_work` uses CDC v1 lengths from
the deterministic upload corpus and checks its digest against the upload
fixture. For this unique-extent object each request authenticates exactly
128 MiB of segment payload. The streamed path then rereads the **full
length** of each intersecting extent. The buffered path rereads zero
extent bytes through 128 KiB, including at the tail. Each prediction
covers one read. Paired measurements report process-wide counters for
both calls. Compare `rchar` and `syscr` deltas to the predicted work
as diagnostics. Process `read_bytes` reports storage reads attributed
to the process. Neither those counters nor the model measure guest
device traffic, filesystem cache residency, or physical media writes.

A routed large range still asks its selected owner for the full object
and authenticates a whole scratch copy before serving the requested
span. It therefore uses the owner's streamed path even when the client
range is small. Router mirror attempt and selection counters count
operations and selected items. Use the direct-owner experiment to
measure the buffered path.

## Recover a stopped owner

1. Pause writes, confirm the old writer has exited, and identify the
   expected volume using the [mount checks](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store).
   Confirm that `payload.v1.seg` and `index.large.v1.redb` are regular
   files on that volume. Keep them together and preserve a stopped
   copy, logs and the acknowledgement ledger before attempting recovery.
   The default profile expects `index.v1.redb`. Both profiles refuse
   the other format's index and mixed pairs.
2. Correct any storage fault, check bytes and inodes, and use the last
   working quotas and feature settings. Strict reopen refuses missing
   files and requires the persisted owner identity before serving.
   Use the same local port as the client configuration.

   ```sh
   FORGE_LARGE_BLOBS=1 FORGE_REQUIRE_EXISTING_STORE=1 \
     forge-service "$LARGE_STORE_DIR" 9092
   ```

3. Before reopening traffic, check the logs and use `forge-service check`
   for a metadata probe on port 9092. Use direct ByteStream reads to
   verify the exact bytes and length of known acknowledged blobs and
   check known action results and dependencies. For the interrupted
   upload, call `QueryWriteStatus` for
   `uploads/<id>/blobs/<sha256>/<size>`. A complete result refers to a
   committed object. Verify it by reading `blobs/<sha256>/<size>`.
   A `NOT_FOUND` result means the upload can be retried from offset zero
   after the acknowledged data checks pass.

Normal startup checks the format, index metadata and quotas. If the
segment ends at the committed boundary, startup skips the full CAS
payload audit. When a large-format segment has a suffix beyond that
boundary, exclusive open checks the committed CAS prefix against one
recovered index revision. It checks contiguous extents, manifest
references, lengths, chunk boundaries and digests, including whole
object digests. Only a successful check allows truncating the suffix
and syncing the segment. This runs before the service confirms the
persisted member ID and binds its listener. Recovery keeps metadata
for each unique indexed chunk and verifies payload a chunk at a time.
Repeated manifest references can make its read work exceed the
physical segment length. Verify action results and their dependency
closure separately.

A prefix that fails the recovery audit prevents startup and leaves
the suffix untruncated. Keep the service stopped and preserve the pair
and logs if recovery fails. Offline trim serves standard volumes only.
A compatible large-owner open is the supported path that can truncate
a large volume's verified unpublished suffix. Reopen can fail before
auditing if the physical segment and action charges exceed the
configured quota.

During serving, a failure after the first append attempt, including a
failure in the final payload sync, fences reuse and charges the full
reservation until reopen. A surviving suffix remains unpublished.
Verified reads can still use the preceding indexed prefix while the
index is healthy. A redb I/O error during mutation fences the index and
requests a restart, including errors before commit. A lost reply after a
successful index commit can leave a complete object. Check the ledger
after strict reopen before retrying.

## Roll back to a standard owner

For rollback, pause clients and stop the large owner. Point the standard
service at a separate initialized standard volume, leave
`FORGE_LARGE_BLOBS` unset, and verify its contents before resuming
traffic with the 16 MiB limit. Preserve the large volume for inspection
or later reopening with a compatible build. Refill from authoritative
artifacts as needed. A flag change on the same volume cannot convert
the format.

## Verification

On Linux, use the focused direct-owner tests with cached dependencies.
Use the separate [large-router suite](VERIFICATION.md#large-object-authorities)
for router startup, live growth, triple verification and authority scratch
pressure. Use the [two-ack recovery drill](LARGE_REPAIR.md#verify-in-a-disposable-lab)
for owner loss, repair and strict authority reopen.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml \
  --test large_profile --test streamed_limits --test streamed_artifacts \
  --test large_output --test large_interrupted --test large_boundaries \
  --test large_proxy_cap
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --lib large_
```

`large_profile` checks startup capabilities, the batch boundary,
incompatible settings and exact small-blob readback after strict
reopen. `large_boundaries` resets a finished upload before end of stream and
`large_proxy_cap` checks the smaller frontend envelope.
`streamed_limits` exercises the default upload limit, two
staging slots and cancellation. `streamed_artifacts` includes a
64 MiB plus 37 byte fixture with duplicate admission, malformed and
interrupted streams, exact range reads and process restart after an
acknowledged write. `large_output` checks inventory, action dependencies
and rejection of a damaged blob. `large_interrupted` interrupts a real
loopback append using a disposable child file limit. It checks refusal
to truncate over committed corruption and successful strict recovery
and retry at exact quota. Library fixtures cover format separation,
prepared plans, index failure fencing and recovery checks. These local
tests leave power-loss durability and sustained mixed-load costs open.
See [grouped append verification](VERIFICATION.md#grouped-payload-appends)
for the shared segment transaction and buffered-owner failure cases.
