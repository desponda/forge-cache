# Live growth for a local large-object cluster

Use `grow-live` to append one three-owner group while a large-object
authority is serving. This procedure uses one Linux action authority,
dedicated loopback owners and three acknowledgements for every assigned
triple. Each append increases the committed generation by one. Fresh
placements start at generation 1 with 1, 2, 4 or 8 groups. An append can
leave an intermediate group count such as three, up to eight groups total.

## Identify the profile and prepare capacity

Start fresh deployments with the [large-cluster setup procedure](LARGE_CLUSTER.md#start-a-new-placement).
Keep owner, action and scratch directories private. Confirm the intended
mounts, owner ports and identities before changing placement. Use matching
binaries and preserve both the current and proposed ordered port lists.

| Role | Required settings |
| --- | --- |
| Each owner | Run `forge-service DIR PORT` with `FORGE_LARGE_BLOBS=1` and `FORGE_LARGE_INVENTORY=1`. Keep retention, owner tracking and prefill disabled. `FORGE_LOCAL_VERIFY` stays off unless opting into large `GetActionResult` checks. If enabled, set it on every current owner before starting the authority and on each proposed destination owner before append. |
| Authority | Run the explicit `forge-service cluster ACTION_DIR PORT P1,P2,P3 ...` with at least one triple, `FORGE_MIRROR_ACKS=3` and `FORGE_CLUSTER_SPOOL_DIR` pointing to an existing absolute private directory separate from the action directory. Keep owner-only settings out of this process. `FORGE_LOCAL_VERIFY` stays off by default. When opted in, set it only after all current owners are ready with the setting. Keep `FORGE_CLUSTER_READ_FALLBACK` and `FORGE_EDGE_REPAIR` unset or `0`. |
| Control client | Run `forge-service grow-live ACTION_DIR GENERATION WEIGHT P1,P2,P3` on the authority host as its user. Clear the spool and dashboard settings from the control client environment. |

With large local verification enabled, authority startup and each live
append make one implicit empty-blob `ContentVerifier/Verify` probe per
responding pinned owner. A responding owner without the service refuses
fresh placement startup or append. Strict reopen can still admit one
disconnected endpoint. This readiness check does not replace a dependency
proof. The option changes only fresh `GetActionResult` file dependency
verification, including directory leaves. Growth copies and repair retain
their existing verification paths, and action publication still requires
three verified copies. Use the [large-router rollout and rollback
procedure](LARGE_ROUTER.md#opt-in-to-action-dependency-verification) for the
service restarts.

This example uses three acknowledgements and explicit processes.
See [supervised startup](LOCAL_CLUSTER.md#use-dedicated-large-owners)
and [two-copy growth](LARGE_REPAIR.md#append-a-triple-while-serving)
for those variants. All three exclude `cluster-current`, edges,
shared-catalog routing and standard offline placement or repair workflows. `FORGE_CLUSTER_PARALLEL` defaults to serial foreground
mirror calls and selects ordinary foreground scheduling. The large-object
copy path performs destination checks and uploads serially. The optional
[large dashboard](LARGE_CLUSTER.md#inspect-large-cas-metadata) reads pinned
metadata and can report unknown copies when an owner is unavailable.

Large owner volumes pair `payload.v1.seg` with `index.large.v1.redb`
and persist an owner identity. Owner calls use a profile-bound
`large-v1.<member-id>` pin. The authority keeps a standard action store
and a placement receipt that binds the generation to a fingerprint.
Its `placement.v1` has the `forge-large-static-v1` header, the original
ordered triples and a checksum. The base file stays unchanged on append.
The checksummed `members.v1` carries the pinned identities and, after
growth, the appended triples and weights. Preserve the whole action
directory, including any internal `members.pending` staging file.

### Limits and headroom

- The default instance accepts SHA-256 blobs up to **128 MiB** over
  ByteStream. Batch operations retain the **3 MiB aggregate** limit.
  Uploads accept at most 16,384 messages. Full large-owner responses use
  data frames of at most 64 KiB. Blobs through 16 MiB use buffered upload
  handling.
- The authority has **two reservations and 256 MiB of aggregate declared
  scratch bytes**. Large reads, uploads and the walker share that budget.
  Each owner separately allows two staged uploads of up to 128 MiB on
  its store filesystem. The directories must support `O_TMPFILE` and
  read-only reopen through `/proc/self/fd`. The authority keeps an
  exclusive directory lease. Active files are anonymous.
- Size each owner filesystem for the durable payload, its redb index,
  up to 256 MiB of staging, filesystem overhead and operating headroom.
  Budget the authority scratch separately from the action volume. Allow
  all three destinations room for their copies of the moved working set
  and foreground writes. Existing source copies can remain. Apply the
  owner byte, object and part limits as well as filesystem space checks.
  A positive `FORGE_MIN_FREE_BYTES` samples headroom during owner
  staging and durable admission. These checks and the scratch accounting
  provide logical admission limits. Available filesystem blocks can
  change after a check.
- Budget process buffers, redb memory and filesystem page cache
  independently. A full authority scratch file adds 64 KiB of
  SHA-256 block proofs. File length, inode allocation, RSS, page cache
  and device I/O measure different quantities.

### Foreground and background admission

Each owner and the authority has four active ByteStream transfer slots,
with up to 16 transfer waiters and a two-second queue wait. That
admission is separate from scratch. After transfer admission, a
foreground large read reserves scratch before owner dispatch, and a
large write reserves it after decoding the first frame. If both scratch
slots are occupied, foreground scratch admission returns
`RESOURCE_EXHAUSTED`. A range read still needs a verified full-object
fetch. The authority checks exact length, SHA-256 and terminal status
before replay and authenticates each intersecting 64 KiB scratch block
before forwarding bytes from it.

For one moving large blob, the walker polls for up to two seconds to
take a transfer slot while leaving at least one free. The large path
keeps that reserve through its final admission attempt. It verifies
all three destination copies or clean misses first, then reserves one
scratch file only if it must fetch a missing copy. Scratch waiting uses
the source peer's existing deadline and lasts at most two seconds.
The walker leaves the last free scratch slot for foreground requests
during the first 50 ms, then may take it. It holds no owner read channel
while waiting for scratch. Large destination uploads are serial, using
the shared upload-body pool. Each admission waits up to two seconds
and takes one slot only when at least three are free, leaving two for
foreground requests at the time of admission. There is no last-slot
fallback for large-object uploads. A prior cancelled upload may still
hold its transport charge.

The walker scans pinned source inventories in pages of 128 and processes
one moving key at a time. It charges 1 ms per moving key plus logical
bytes at 32 MiB/s, with up to 4 ms of accumulated credit. If foreground
writers are active, it can yield for 75 ms at most once per 250 ms.
Pacing accounts for one logical copy. Actual traffic includes owner
verification reads, up to three destination writes, readback and
foreground traffic. See the [pacing model](LIVE_PACING.md) for the
standard-object copy path and common inventory retry rules.

The copy uses five-second peer payload deadlines through 16 MiB and
eight-second deadlines above it. Each large source fetch, destination
upload and verification readback has its own deadline, including terminal
status. Progress leaves the deadline unchanged. The same readback limits
apply to the final action audit. A foreground large upload has a shared
25-second replay deadline after staging, including both waves if it moves
during growth. Cancellation can skip queued file work. A running
filesystem operation keeps its reservation and transfer charge until it
returns.

## Append one group

Start all three destination owners on their recorded unused ports with
large inventory enabled. Verify the current authority serves and every
active and proposed owner is reachable. Check headroom before issuing the
command. The example expands generation 1 by adding an ordered triple
with weight 2. Valid weights are 1 through 256.

```sh
env -u FORGE_CLUSTER_SPOOL_DIR -u FORGE_CLUSTER_DASHBOARD \
  forge-service grow-live "$ACTIONS" 1 2 19201,19202,19203
```

The control socket is local to the action-directory identity and user.
Connection and request handshakes have three-second deadlines. The
control client waits for the result without an overall command deadline.

The authority first checks the committed generation and proposed pins.
Once the write bridge is active, requests admitted on existing
connections also use it. Earlier RPCs have up to 35 seconds to drain
before the inventory scan begins. Reads still use the original placement.
Unmoved writes stay on their assigned triple. A moving write requires
the entire destination triple before running on the original triple.
A destination failure refuses the affected moving write. The strict
large profile cannot acknowledge it solely on the old route.

The walker skips historical keys that no longer belong to the source
group. A good destination copy is kept. Only a clean missing result
allows a copy write. Each written replica is verified before
publication. An unreachable owner, bad pin, bad payload, exhausted
admission or failed readback can stop the append.

The ActionCache stays on the local authority. An action may reference
[up to 192 MiB of distinct dependencies](LARGE_CLUSTER.md#publish-and-read-action-results),
including 128 MiB files and supported directory outputs. Distinct stdout
and stderr digests have a combined 64 MiB limit. Repeated references count
once. The final dependency audit allows 45 seconds per large action.
The bridge checks new or replaced actions against the next placement.
Before publication the authority also scans existing action rows and
verifies their dependencies on all three assigned owners in the proposed
layout. It streams large payloads for that audit without retaining a
scratch copy. Missing or damaged dependencies can prevent publication
even after the inventory copy finishes.

Require exit zero and `generation=2` for the example. Save the returned
generation and the full ordered list for restart. The report includes
`scanned`, `moved`, logical `bytes`, replica copy `writes` and
audited `actions`. A moved digest may require zero writes when all
three destination copies already verify. Verify sampled acknowledged
blobs, their assigned copies and representative action outputs after
publication.

## Recover a refusal or a lost reply

- A confirmed pre-publication reply starting with `live growth refused:`
  leaves the original generation serving. Resolve the reported fault.
  Restore unavailable owners on the same volume, identity and port.
  Let prior requests drain if the authority reports a previous
  transition is still draining. Retain complete destination copies.
  After confirming the original generation, reissue the original
  generation, weight and destination list. The walker starts another
  verified scan and can reuse verified copies. Partial destination work
  does not constitute a cluster acknowledgement.
- Closing the control connection during planning cancels async owner
  checks. A queued placement load can be skipped. A running blocking
  load must release its lock before another append. Disconnect before
  publication is claimed can also cancel copying or the action audit.
  Once publication is claimed, the authority can finish after the
  client disconnects. An incomplete reply or authority exit leaves
  the committed generation uncertain until verified.
- For an uncertain result, suspend further placement changes and
  preserve all volumes, the original base and both ordered port lists.
  Reap the authority before reopening its action and scratch
  directories. Restore the owners in strict mode and attempt the full
  proposed ordered list using the command below. If the exact error is
  `large cluster groups differ from committed membership`, try the
  preceding ordered list with the same strict settings. On a pin,
  format, receipt or volume error, preserve the diagnostic and resolve
  that failure before continuing. Keep the on-disk membership and
  receipt intact. After readiness, verify acknowledged data. If the
  successor is active, use its generation for any further append. If
  the original is active, resolve the original failure before retrying.

## Strict reopen after publication

Stop and reap the original processes and verify the mounts. Reopen each
owner with its original path, port and quotas, for example:

```sh
FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=1 \
  forge-service "$OWNER1" 19101
```

After the owners are ready, use the same authority and scratch directories.
For a successful append from the initial triple `19101,19102,19103`,
the full expanded command is:

```sh
FORGE_CLUSTER_SPOOL_DIR="$SCRATCH" FORGE_MIRROR_ACKS=3 \
  FORGE_REQUIRE_EXISTING_STORE=1 forge-service cluster "$ACTIONS" 19000 \
  19101,19102,19103 19201,19202,19203
```

The authority reads the generation from disk. It checks the base,
profile, committed order, action receipt and owner pins before serving.
If local verification is enabled, retain `FORGE_LOCAL_VERIFY=1` on every
large owner and the authority at strict reopen.
Strict startup can tolerate one qualifying disconnected endpoint across
the placement. Affected writes still require all three acknowledgements.
Restore the full placement before the next append. Verify exact
acknowledged bytes and terminal status through the authority and directly
on the assigned owners, then retrieve the recorded action results.
See the [Linux verification drills](VERIFICATION.md#large-cluster-live-append)
and [production requirements](PRODUCTION.md) for the evidence and its
single-host scope.

## Check quota, scratch and range behavior in Linux

Use a fresh disposable Linux guest, a private `TMPDIR` on the intended
ext4 test mount and cached locked dependencies. Run each ignored test
individually and check that exactly one test passed. Keep the service
revision and the exit status with each log.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test large_cluster \
  quota_retry::large_growth_retries_same_target_after_quota_refusal \
  -- --exact --ignored --nocapture --test-threads=1
```

The quota drill fills one destination's configured payload budget with a
17-byte acknowledged object. It requires a durable quota refusal on the
moving 16 MiB+ object while a stationary foreground write succeeds.
Both acknowledged objects must remain readable from the old route. After
strictly reopening the full owner with the same pin and more quota, the
retry must write one missing replica, verify all destinations and commit
generation 2 once. The fixture uses a store quota on a disposable volume.

Capture the overlap and serial envelope checks separately:

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test large_cluster \
  envelope::large_cluster_observes_overlapping_upload_scratch \
  -- --exact --ignored --nocapture --test-threads=1 > overlap.log 2>&1
CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test large_cluster \
  envelope::large_cluster_observes_128_mib_process_and_scratch_envelope \
  -- --exact --ignored --nocapture --test-threads=1 > envelope.log 2>&1
```

After confirming both exits, run the receipt verifier. Use `combined`
for a single sequential transcript with one complete result of each
kind. Keep one trial per input so repeated runs retain their own identity.

```sh
CARGO_BUILD_JOBS=1 cargo run --locked --offline \
  --manifest-path native/service/Cargo.toml --example large-observations \
  -- overlap overlap.log
CARGO_BUILD_JOBS=1 cargo run --locked --offline \
  --manifest-path native/service/Cargo.toml --example large-observations \
  -- envelope envelope.log
```

The overlap receipt reports the two declared object lengths as well as
the 96 KiB of logical bytes actually present at the two-inode gate.
Allocation is a separate inode statistic in bytes. The serial receipt
reports per-field maxima over samples from each process. The fields may
peak at different times, and adding maxima across processes cannot
establish a simultaneous footprint. The final `VmHWM` observation can
differ from the largest procfs sample. Treat RSS, logical file bytes,
allocated bytes and declared reservations as distinct quantities. The
receipts establish bounded fixture states and successful verified reads.
They provide no device write count or page-cache residency measurement.

For a direct-owner range comparison, build the driver once and pass
trusted local control and candidate owner binaries in alternating order.
Keep the port, guest, filesystem, shape, load and duplicate setting
constant within each pair. The optional duplicate prelude reproduces
the historical load sequence for the original offset.

```sh
CARGO_BUILD_JOBS=1 cargo build --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example large-range-cost
native/service/target/release/examples/large-range-cost \
  "$FORGE_OWNER" 19341 historical idle --duplicate-before-read
```

The `head` and `tail` shapes read 128 KiB at opposite ends of the same
128 MiB object. `whole` reads the full object. `historical` uses the
older mid-object range of 256 KiB plus 37 bytes. Run `idle` and `pair`
separately. In `pair`, two concurrent foreground reads contribute to one
owner process counter delta. Response header time includes full-object
verification. First data time also includes the work to find and reread
the first intersecting chunk. Completion includes exact validation in
the client. Compare the first read and immediate repeat both after
upload and after strict process reopen. The reopen leaves OS page cache
uncontrolled. Use process `rchar`, `syscr` and `read_bytes` deltas to
compare read work at matching phases and loads. These counters cover the
entire owner process. They do not attribute activity to a file, queue
wait, or physical storage device.
