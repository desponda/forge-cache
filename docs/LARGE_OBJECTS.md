# Large objects on a dedicated native owner

The opt-in Linux profile serves trusted clients directly over loopback.
Set [`FORGE_LARGE_BLOBS=1`](NATIVE_CONFIG.md#owner-only-settings) on a
direct standard owner to advertise a maximum CAS blob size of 128 MiB
(134,217,728 bytes). The default profile advertises 16 MiB. Both
profiles enforce a 3 MiB aggregate limit for batch reads and updates.
Transfer larger blobs using ByteStream with identity encoding, a
SHA-256 digest and the default instance.

Run this profile on a fresh, dedicated directory on the intended
filesystem. The filesystem must support anonymous temporary files
(`O_TMPFILE`) and the serving process must be able to reopen them
read-only through `/proc/self/fd`. Startup probes both operations.

```sh
FORGE_LARGE_BLOBS=1 forge-service "$LARGE_STORE_DIR" 9092
```

Keep retention, owner tracking, prefill source and local replica
verification disabled. The profile is append-only. It serves direct
CAS presence and reads, and verifies large action dependencies using
the local store. Use the default profile for guest owners, frontends,
cluster authorities and clustered storage replicas. The candidate
exports no cluster enrollment identity from a large owner. Its
persisted identity is used for strict volume reopen. Keep the large
volume out of the stock Helm chart and current offline maintenance,
repair, scrub, reclaim and growth commands.

## Capacity and transfer cost

Budget up to **two 128 MiB anonymous scratch files per owner** on the
same filesystem as the store. A slot covers the scratch reservation,
open file, verification and durable admission. Cancelling an RPC
does not release a slot while a blocking job still owns the file.
A third staged upload is refused with `ResourceExhausted`. ByteStream
also shares the owner's four active transfer slots and bounded wait
queue. Blobs up to 16 MiB use the buffered upload path.

Size the filesystem for the durable byte quota plus up to 256 MiB of
scratch, index and filesystem overhead, and operating headroom.
`FORGE_MAX_BYTES` charges the payload segment and live action bytes.
Scratch and the redb index are separate filesystem costs.
When positive, `FORGE_MIN_FREE_BYTES` samples available bytes for the
declared scratch file and later for the missing chunks while scratch
is live.
The checks are advisory. Staging slots bound concurrent demand
without allocating filesystem blocks in advance. Byte, object and
part limits still apply, and exhausted quota or scratch space can
cause `ResourceExhausted`. A declared upload above 128 MiB is
rejected before scratch is opened. The owner has a 30-second request
timeout and a separate 30-second watchdog for a prepared ByteStream
read response.

For a staged write the owner writes the full input to scratch and
requires the exact length, finish marker and clean end of the request.
It then rereads scratch to verify the digest, scans it again to plan
chunk admission and rereads the missing chunks for append. The owner
checks the bytes of reused chunks. It syncs missing chunks in groups
of up to 4 MiB and 64 chunks, then commits the index before
acknowledging. For a fully unique payload this entails a full logical
write to scratch and another to the segment, with verification and
replay reads. Deduplication can reduce segment writes while the
staging and verification costs still apply. These are file-level
operations. Page cache, filesystem overhead and the device determine
physical I/O.

The upload path bounds the buffered data by frame and chunk windows
and the append-group buffer. It retains chunk metadata for planning.
This trades extra scratch I/O, hashing and time under the writer lock
for bounded payload memory. For a large read, the owner authenticates
the entire object before returning any bytes, even for a short range.
It then rereads and checks the chunks needed for the response and
sends frames of at most 64 KiB. Whole-object verification can raise
first-byte latency and read cost. Measure CPU, read and write bytes,
admission refusals and foreground p99 under matched workloads before
drawing throughput conclusions.

## Reopen and rollback

The large volume contains `payload.v1.seg` and
`index.large.v1.redb`. The default volume uses `index.v1.redb`.
Each format rejects the other's index. Keep each segment and index
together, record the intended mount externally, and stop the prior
writer before reopening or taking a recovery copy.

After initialization, use strict reopen with the same profile and
quotas. It requires the existing regular file pair and its persisted
owner identity.

```sh
FORGE_LARGE_BLOBS=1 FORGE_REQUIRE_EXISTING_STORE=1 \
  forge-service "$LARGE_STORE_DIR" 9092
```

After an interrupted upload, check the committed digest and length
with `QueryWriteStatus` and verify expected bytes via ByteStream.
Status describes committed CAS data, so retry an absent object from
offset zero. A disconnect after durable publication can leave a
committed object even if the client missed the reply. Keep an external
list of acknowledged objects and verify the important contents before
resuming traffic. Anonymous scratch closes when the last descriptor
is gone. A segment write or sync failure requires reopening for
further appends, and an uncertain index commit fences the serving
process. An interruption during segment append or index commit can
leave an unpublished suffix charged against the byte quota. Recovery
of these tails remains under development. Preserve the pair and logs
on uncertain recovery and leave the segment and index untouched.

For rollback, pause clients and stop the large owner. Point the standard
service at a separate initialized standard volume, leave
`FORGE_LARGE_BLOBS` unset, and verify its contents before resuming
traffic with the 16 MiB limit. Preserve the large volume for inspection
or later reopening with a compatible build. Refill from authoritative
artifacts as needed. A flag change on the same volume cannot convert
the format.

## Verification

On Linux, use the focused repository tests with cached dependencies.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml \
  --test large_profile --test streamed_limits --test streamed_artifacts
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --lib large_
```

`large_profile` checks startup capabilities, the batch boundary,
incompatible settings and exact small-blob readback after strict
reopen. `streamed_limits` exercises the default upload limit, two
staging slots and cancellation. `streamed_artifacts` includes a
64 MiB plus 37 byte fixture with duplicate admission, malformed and
interrupted streams, exact range reads and process restart after an
acknowledged write. The library fixtures exercise index format
separation and large-object admission and read checks. These local
tests leave power-loss durability, sustained mixed-load costs and
automatic recovery of interrupted append tails open.
