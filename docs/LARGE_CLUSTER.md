# Large objects on a local cluster

The standard Linux build can serve a loopback profile with one action
authority and triples of dedicated owners. The authority supports appending
one triple at a time with `grow-live`. It serves SHA-256
blobs up to 128 MiB (134,217,728 bytes) via ByteStream in the default
instance. Batch calls retain the 3 MiB aggregate limit. Use the explicit
setup below for independently managed owners, or the [supervised local
launcher](LOCAL_CLUSTER.md#use-dedicated-large-owners) for the first triple.
For two routers sharing a catalog, use the separate
[fixed-roster large team profile](LARGE_TEAM.md).

## Publish and read action results

The local large authority allows each output file, including a leaf of a
supported directory output, up to **128 MiB**. Each action can reference
up to **192 MiB** of distinct CAS dependencies, including files, log
blobs, Tree descriptors and separately referenced Directory records.
Count each digest and size pair once. Within that total, distinct stdout
and stderr digests have a combined **64 MiB** limit, even if a log blob
also appears as an output file. The 1 MiB encoded result limit and the
[directory limits and publication switch](DIRECTORY_OUTPUTS.md) still apply.
Upload output bytes to CAS first. Direct owner and standard authority
action results retain the 64 MiB aggregate dependency limit.

Publication streams and verifies every dependency from all three pinned
owners in its assigned triple, even under the two-ack CAS policy. During
an append, moving dependencies also need their destination proof, and the
final audit checks all three destination copies for committed action
dependencies on the new placement. Lookups can verify each dependency
from a surviving replica. The authority uses one 25-second deadline for
each action's dependency proof. Large file checks verify the whole blob
without retaining its bytes in the action response. The final action audit
during growth allows 45 seconds per action. Binaries with the older 64 MiB
budget can reject a hit or an append once a larger action is stored.
Review [downgrade limits](decisions/0028-large-action-files.md#recovery-and-downgrade)
before enabling this profile on an existing authority.

## Start a new placement

Use the explicit `cluster ACTION_DIR PORT P1,P2,P3 ...` command with
at least one triple. Supply 1, 2, 4 or 8 triples of distinct nonzero
loopback owner ports. Keep owner, router and optional inventory ports
distinct.

Use fresh private directories for the owners and the action store.
Give the action authority its own existing, absolute scratch directory
with exclusive use. Put it outside the action and owner stores. The
scratch filesystem must support `O_TMPFILE`
and read-only reopening via `/proc/self/fd`. Start every owner with
`FORGE_LARGE_INVENTORY=1` so its pinned CAS inventory is available for
live growth. On a disposable Linux host or guest, set `TEST_VOLUME`
to the absolute path of an existing writable directory on the intended
mounted filesystem. Create the fixture as the user who will run the
authority and its control command.

```sh
umask 077
LAB=$(mktemp -d "${TEST_VOLUME:?set TEST_VOLUME}/forge-large.XXXXXXXX") || exit 1
ACTIONS="$LAB/actions"
SCRATCH="$LAB/scratch"
OWNER1="$LAB/owner-1"
OWNER2="$LAB/owner-2"
OWNER3="$LAB/owner-3"
mkdir "$ACTIONS" "$SCRATCH" "$OWNER1" "$OWNER2" "$OWNER3" || exit 1
```

Save these paths for all supervised processes and restarts. Keep logs
outside the owner, action and scratch directories so initialization
sees empty directories. Start the three owners as separate supervised
processes and wait for readiness before starting the authority.

```sh
FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  forge-service "$OWNER1" 19101
FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  forge-service "$OWNER2" 19102
FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  forge-service "$OWNER3" 19103

FORGE_CLUSTER_SPOOL_DIR="$SCRATCH" FORGE_MIRROR_ACKS=3 \
  FORGE_REQUIRE_EXISTING_STORE=0 forge-service cluster "$ACTIONS" 19000 19101,19102,19103
```

Keep `FORGE_LARGE_BLOBS` and `FORGE_LARGE_INVENTORY` on the owners only.
Keep owner retention, owner tracking and prefill disabled. These commands
use streamed checks. For an optional [file check at the owner](LARGE_ROUTER.md#opt-in-to-action-dependency-verification),
enable the verifier on every owner before enabling it on the authority.
On the authority, leave `FORGE_CLUSTER_READ_FALLBACK` unset or set it
to `0`. The `1` early-fallback setting is incompatible with this
profile. This procedure uses three acknowledgements.
For a local authority using two acknowledgements, follow the
[repair and growth runbook](LARGE_REPAIR.md). Keep
`FORGE_CLUSTER_SPOOL_DIR` unset for control commands. For this local
authority, `cluster-current`, edges, member replacement and offline
placement changes are unsupported.

## Append a triple while serving

Keep the current authority running with its spool and three-ack policy.
Bring up the three new owners in fresh private directories on distinct
unused loopback ports. Use the same owner flags as for the initial triple.
Confirm that all existing and new owners are reachable with large inventory
enabled. Allow room on each destination for its moved payloads and on the
authority for scratch, alongside the space already needed for foreground
traffic. Use the same release build across the authority and owners.

Run the control command on the authority host as its user. Use the current
committed generation and a weight from 1 through 256. A fresh placement
starts at generation 1. For the first append in this example, prepare
the destination directories:

```sh
umask 077
OWNER4="${LAB:?use the original fixture root}/owner-4"
OWNER5="$LAB/owner-5"
OWNER6="$LAB/owner-6"
mkdir "$OWNER4" "$OWNER5" "$OWNER6" || exit 1
```

Start each destination owner as a separate supervised process:

```sh
FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  forge-service "$OWNER4" 19201
FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  forge-service "$OWNER5" 19202
FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  forge-service "$OWNER6" 19203
```

After all three are ready, record the requested generation, weight and
ordered destination triple before submitting the append.

```sh
env -u FORGE_CLUSTER_SPOOL_DIR -u FORGE_CLUSTER_DASHBOARD \
  forge-service grow-live "$ACTIONS" 1 2 19201,19202,19203
```

Require exit zero and `generation=2` for this append. Record the new
generation and append the destination triple to the saved ordered
startup list. Use generation 2 as the input for a subsequent append.
The base in `placement.v1` stays byte-for-byte the same. Live appends
can produce intermediate counts such as three groups, up to eight
total. The initial 1, 2, 4 or 8 restriction applies at bootstrap.

While the bridge is active, a moving upload must reach all three
destination owners before the authority writes to the original triple.
The background walk verifies the required destination copies and the
authority checks action dependencies before publication. The copy rate
accounts for logical input bytes. Destination traffic and verification
reads add to that cost. Old copies can remain after success.

### Deadlines and cancellation

The control socket uses three-second handshake steps. The CLI then waits
for the publication result. That wait has no overall command deadline.
After the bridge starts, pre-transition requests have up to 35 seconds
to drain before the first source inventory page.

For an object above 16 MiB, each source fetch, destination upload and
streamed readback in the copy has its own eight-second peer deadline.
This includes terminal status and verification. Progress on the wire
leaves the deadline unchanged. The eight-second limit also applies
when the final action audit streams a large dependency and retains no
payload. Objects through 16 MiB use the five-second payload deadline.
These are per-peer operation limits. Admission waits, pacing and the
remaining replicas add to elapsed time.

Closing the control connection during planning cancels the async owner
checks before installing a bridge. The authority aborts any queued
placement load. If the blocking load has started, the authority waits
for it to finish and release any placement lock before starting another
append. A disconnect during copying or the action audit cancels the
attempt if the authority has yet to claim publication. Completed
destination copies can remain, and the old placement continues to serve.

Once the authority claims publication, it can finish even if the control
connection closes. A lost reply leaves the outcome unknown. See the
[publication sequence](LIVE_GROWTH.md) and [logical pacing model](LIVE_PACING.md).

### Recover a failed or interrupted append

1. Preserve the action volume, original and destination owner volumes,
   and both ordered port lists. On a confirmed pre-publication refusal
   from the running authority, the old placement stays active. Resolve
   the specific failure before retrying. For capacity pressure, allow
   active scratch work to release its reservations. For a failed owner,
   restore the same volume, identity and port with strict owner reopen.
   Keep completed destination copies for verification on retry.
2. After a lost reply or authority exit, suspend other placement changes.
   Stop and reap any previous authority before opening its directories.
   Start or restore the original owners and the proposed destination
   owners on their saved ports. For an explicit authority, try the full
   proposed list with the [strict restart command](#reopen-and-verify). Readiness confirms
   that the proposed membership matches the durable action receipt.
   If startup refuses specifically because the groups differ from
   committed membership, try the previous list with the same strict
   settings. For any other error, preserve the diagnostic and resolve
   the pin, volume or receipt problem before proceeding. Keep
   `placement.v1`, `members.v1`, and any `members.pending` file intact.
   With the supervised launcher, use its original arguments and strict
   reopen. Confirm the recovered generation using the [large dashboard's
   JSON view](#inspect-large-cas-metadata) before retrying.
3. Verify known acknowledged blobs and actions through the reopened
   authority and check their assigned replicas directly. If the
   successor is active, record it and use its generation for future
   appends. If the previous placement is active, retry the same
   generation, weight, ports and destination identities. The retry
   performs another verified scan. Partial destination data and a
   previous copy report alone do not establish publication.

## Inspect large CAS metadata

With large inventory already enabled on every owner, add
`FORGE_CLUSTER_DASHBOARD=1` and `FORGE_INVENTORY_PORT=18080` to the
authority command, using a free port distinct from the gRPC ports.
Request `/api/cluster?group=0` on that HTTP listener. Use `/capacity` or
`/api/capacity` on the same listener for [quota and disk usage](CAPACITY.md).
Each probe checks the large inventory profile and the pinned owner. A lost
owner makes the sample incomplete and leaves its group's headroom unknown.
The local `cluster-capacity` command reads standard layouts only.

The dashboard accepts objects through 128 MiB from profile-confirmed,
pinned owner pages. An unreachable owner supplies unknown copy status.
A mismatched profile or malformed response fails the page. Listing
uses index metadata. Check exact bytes through ByteStream for content
integrity. Keep `FORGE_PREFILL_SOURCE` disabled and leave RAM and
transfer configuration at the limits described below.

## Capacity and failure behavior

- Budget **two anonymous scratch files of up to 128 MiB each** per
  authority, shared by large reads, uploads and migration. Each owner has
  its own two-file staging allowance in addition to its durable payload quota.
  A full authority spool carries 2,048 SHA-256 block digests, or
  **64 KiB of digests per file**. Budget for replay buffers, protocol
  buffers, filesystem page cache and index memory as well. The scratch
  allowance bounds logical file space. It does not reserve filesystem
  blocks or cap process memory.
- Large migration waits up to two seconds for a transfer permit while
  requiring a spare permit at admission. Scratch admission is independent.
  One moving object can occupy one scratch file through its upload
  replays and destination readbacks.
  One other scratch-backed operation can overlap if it acquires the
  remaining slot. Foreground reads and uploads compete for that slot.
  The walker waits up to two seconds for scratch within the peer deadline.
  During the first 50 ms it leaves the last free slot to foreground work.
  It may then borrow that slot. It never takes two reservations at once,
  and waiting for scratch holds no remote read channel. Foreground requests
  still receive an immediate refusal if all scratch is occupied.
  A scratch refusal, transfer timeout or missing owner can stop
  growth. After confirming the committed generation, reduce simultaneous
  large transfers before retrying.
- A large read reserves scratch before dispatch to a pinned owner.
  If scratch capacity is occupied, the router refuses with
  `RESOURCE_EXHAUSTED`. Even a short range requires a whole-object
  fetch and an exact length, SHA-256 and successful terminal status
  before replay. The router can try another pinned owner during the
  fetch, within the original deadline. Local scratch failure stops the
  request. If the response fails during replay, discard it and issue a
  fresh read.
- A large upload is staged and authenticated before forwarding to the
  selected triple. The router requires all three exact
  acknowledgements. After staging, a foreground upload has one 25-second
  replay deadline, shared across both triples for a moving upload during
  growth. Every authority scratch replay verifies the full
  intersecting file-aligned 64 KiB block before releasing any bytes
  from that block. A bad block or short scratch read stops the transfer
  with an error even if a verified prefix has already been sent. A
  failed or disconnected upload can leave copies on some owners. Once the triple
  is healthy, check `QueryWriteStatus` or retry the immutable upload
  from offset zero.
- Cancellation can skip queued file work. Running I/O retains its
  scratch reservation and transfer permit until it returns. An owner
  verification worker already waiting for the store lock retains its
  storage slot and transfer permit until it can check cancellation after
  acquiring the lock. If verification has begun, it can stop between
  manifest entries or digest inputs, including repeated extents. The
  owner opens a successful response after full verification.

## Reopen and verify

Stop and reap the original processes and verify the intended mounts
before restarting. A transport drain deadline can expire while a
filesystem worker still holds the scratch lease. Preserve each owner's
`payload.v1.seg`, `index.large.v1.redb`
and member identity. Keep the action directory intact, including
`placement.v1`, the profile-bound `members.v1` and the action database
with its placement receipt. Use fresh private owner, action and scratch
directories when moving from unpublished development prototypes. Their
on-disk formats have no supported migration.

Restart owners with their original ports and flags, including large
inventory, and set `FORGE_REQUIRE_EXISTING_STORE=1`. For example, use
these settings for the first owner and each of the other five on its
own path and port:

```sh
FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=1 \
  forge-service "$OWNER1" 19101
```

After the owners report readiness, restart the authority
with the same spool settings and the **full committed list in order**.
List the original triples first, then each appended triple in publication
order, keeping the member order within each triple. For the two-triple
generation-2 result of the preceding example, run:

```sh
FORGE_CLUSTER_SPOOL_DIR="$SCRATCH" FORGE_MIRROR_ACKS=3 \
  FORGE_REQUIRE_EXISTING_STORE=1 forge-service cluster "$ACTIONS" 19000 \
  19101,19102,19103 19201,19202,19203
```

The explicit restart command takes the ordered triples as arguments. It loads
the generation from the persisted membership. Strict reopen checks the
saved base, committed membership, action receipt and original large-owner
identities and capabilities. It can
start with one disconnected owner across the placement. Writes to
that owner's triple still need all three acknowledgements. Inspect the
startup error and restore the intended owner or mount if a pin or
volume check fails. For a supervised restart, use the [original launcher
arguments and start the external owners first](LOCAL_CLUSTER.md#use-dedicated-large-owners).

After reopen, check exact bytes and terminal status for known
acknowledged objects through the authority and directly on all three
owners in each object's triple. Check recorded action results as well.
See [volume recovery](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store)
and the [dedicated owner limits](LARGE_OBJECTS.md#capacity-and-transfer-cost).

Run the focused checks from the repository root on Linux.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_router_policy --test large_cluster --test large_cluster_action
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service spool
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service replay_
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service scratch_cancel
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::live::planning_tests::
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::stream::tests::large_readback_uses_wire_work_even_when_it_retains_no_payload -- --exact
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster growth::large_live_append_moves_exact_objects_and_reopens \
  -- --exact --ignored --test-threads=1
```

See the [large-authority verification commands](VERIFICATION.md#large-object-authorities)
for the interrupted owner write and both owner read cancellation regressions.

## Run the serial ceiling tests

Use a disposable Linux guest with 3 GiB of RAM, four vCPUs and a fresh
768 MiB ext4 data image. Keep the boot filesystem, binaries, build
output and logs on separate storage. Mount the data volume with
`noatime` and confirm its identity and `O_TMPFILE` support. A
zero-reserved-percent format on the disposable image can leave more
space available to an unprivileged test user.

With one request active, the fixture sends the 128 MiB object serially
to three owners. Near completion of the third commit, allow for three
128 MiB segment copies, one 128 MiB authority spool and one 128 MiB
owner staging file. That is **640 MiB of live logical file bytes**,
before indexes and filesystem overhead. Later reads need a whole
128 MiB authority spool, even for the short range. The strict reopen
reuses the original three payload files. The owner-loss variant also
stores a 37-byte RAM control on each owner, adding 111 logical bytes
plus allocation overhead. It processes one large request at a time.

Set `TMPDIR` to an existing private directory on the mounted data
volume. Before launch, check at least 704 MiB (720,896 KiB) available
to the test user with `df -Pk "$TMPDIR"`. This leaves a 64 MiB
allowance above the modeled peak. If the check fails, enlarge the
disposable volume. A raw image's capacity alone does not give the
available space. Run only this test with no concurrent tests or other
writers on the data mount.

The router has eight seconds per owner fetch within a 25-second read
deadline. Its three serial upload replays share one 25-second
post-staging deadline. Record timeout failures separately from
out-of-space failures. Use these exact test names from the candidate
checkout with a fresh test image. The historical results below retain
their original source revisions.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster large_cluster_accepts_exactly_128_mib -- --ignored --exact --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster outage::exact_128_mib_read_recovers_from_owner_loss -- --ignored --exact --test-threads=1
```

The second command interrupts a real owner after the relay forwarded
a partial response. It requires the same request to return all 128 MiB
from a verified survivor, a failed fresh read with all owners down and
a successful small RAM read during that outage. After strict reopen of
one owner, it verifies all 128 MiB again. The ordinary Linux suite uses
the same sequence with a 16 MiB + 37 byte blob. Record results by size
and scenario. Timing from the healthy ceiling fixture does not measure
failover or storage amplification.

Record the mount, free blocks before and during the run, the guest's
`MemAvailable` and the router and owner `VmHWM` separately. Anonymous
scratch files consume blocks while open and are absent from directory
listings. Samples can miss a short peak. The RAM figure provisions
this guest trial. It is separate from the heap, transport buffers,
redb and filesystem cache used during the test.

The concurrent maximum is different. With two slots on each of the
four processes, scratch allowances alone total 1 GiB. Adding the
ceiling fixture's three configured 256 MiB owner segment quotas
gives 1,792 MiB before action storage, indexes and filesystem headroom.
Use separate volumes or a larger data image for that experiment.

### Observed ceiling checks

Both exact 128 MiB checks passed and the guests exited zero. Each run
used one ARM64 Linux 7.3.9-0-virt guest on the same physical host, with
four vCPUs, 3 GiB configured RAM and a fresh 768 MiB ext4 data image
mounted `noatime`. The kernel reported 2,979,816 KiB of memory and
`df -h` showed `722.9M` available before each test. Both runs used the
same service binary.

The healthy check at `06df6b88` verified all three copies after strict
restart. At `21e2527c` the test killed the selected owner after a partial
relay response. The same request verified all 128 MiB from a survivor.
With every owner down, a new large read failed before opening a stream
while the 37-byte RAM hit succeeded. Strict reopen of the original
selected owner restored a full verified 128 MiB read. These runs
exercise process loss on one host and leave peak resource use, physical
disk writes and power-loss recovery unmeasured.

### Isolate space pressure

Keep the ceiling test separate from pressure injection. For a router
scratch failure trial, put scratch on its own disposable ext4 mount
and leave all owner volumes and the action index unpressured. Seed and
verify an exact 128 MiB object before pressure. Enable loopback metrics
with `FORGE_INVENTORY_PORT=0`. Between requests use a
fixture-owned filler file on the scratch mount, sync it and recheck
free blocks. Leave about 64 MiB available to the router user. First
verify a 37-byte partial read as a control. The authority buffers
ranges up to 128 KiB in memory while verifying the whole object.
Then sample the counters and request the full 128 MiB object or a
256 KiB range. Both require a full-object scratch file.
Use an unprivileged router and a filesystem without reserved blocks
available to that user. Expect `RESOURCE_EXHAUSTED` before any response
bytes. Across the three peers the read-attempt delta must be one and
the verified-selection delta must be zero. Truncate only the filler,
sync and retry the same read.
Check the exact result, clean terminal status and released scratch space
with all original owners still pinned.

If an owner segment append instead hit `ENOSPC`, restore space on the
original owner volume before strict reopen. A failed append fences
further writes. Reopen can verify the committed prefix and discard an
unpublished suffix. With the full triple back, query the original
upload, retry incomplete data from offset zero and verify the bytes on
all three owners. See the [existing full disk drill](VOLUME_RECOVERY.md#full-disk-drill)
for the standard Store recovery procedure. The ceiling test runs
without deliberate space pressure.

These checks cover a single physical failure domain. See
[production requirements](PRODUCTION.md) for independent host and disk
failure, concurrency and resource measurements.
