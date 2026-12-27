# Online growth with a shared catalog

The Linux quorum profile can append one weighted owner triple while routers
continue serving a shared catalog. Use this workflow in an isolated,
disposable loopback lab. Run matching router, coordinator, and owner binaries.
Keep the same three pinned etcd voters and one dedicated catalog namespace
throughout the operation.

The local bootstrap file from `quorum-init` is immutable. It identifies the
catalog cluster, voters, initial owner pins and acknowledgement policy.
The catalog's `/forge/v1/config` row is authoritative for the current
placement, its revision, and any prepared destination. Routers and coordinators keep using
the original file after growth and restart. Preserve it together with the
catalog. A router restart does not clear a prepared append or its worker claim.

Use the standard-owner procedures below for standard catalogs. For a
shared large catalog, use [large quorum append](#large-quorum-append) with
append-capable binaries.

## Two-copy admission before an append

The examples below use the default three-copy catalog. To exercise growth
with a separately [enrolled two-copy catalog](QUORUM.md#enroll-a-two-copy-catalog),
set `FORGE_MIRROR_ACKS=2` on every Forge quorum command shown, including
each router start and every status or recovery invocation. Keep this
setting throughout prepare, copying, activation and restart. The catalog
enforces strict writes during copying even with this setting.

```sh
FORGE_MIRROR_ACKS=2 "$FORGE" quorum-status "$CONFIG"
```

Require `acks: 2`, `state: active` and `repairs: 0` before attempting a
new prepare. If debt remains, restore the original pinned owners and
allow a matching router to [drain and verify repairs](QUORUM.md#observe-and-recover-the-shared-repair-backlog).
Prepare checks the zero counter atomically with the CONFIG mutation. A
degraded publication that wins the race leaves debt and blocks prepare.
If prepare wins, a stale degraded writer cannot publish under the old
route. After an unconfirmed transition, read status before retrying.

Plan for full-replica writes throughout the prepared interval. Reads still
use current verified copies if an owner goes away. Destination capacity
becomes active at cutover. Keep space for copies from interrupted attempts
and preserve the catalog and stores while investigating.

## Foreground writes during owner loss

In an active two-copy placement, a write can tolerate one transient owner
failure or cooldown omission. Acknowledgement requires the other two
owners and a catalog transaction that records the immutable receipt and
durable repair ticket. During prepare, stationary writes require the entire
current triple, and moving writes require the entire destination triple
first and the entire current triple second. A current-owner failure can
refuse a write while the append remains prepared. Restore the current owner
or explicitly abort if the append must stop.

A moving `BatchUpdateBlobs` or ByteStream `Write` can trigger a foreground
abort in a two-copy catalog when a destination owner RPC reports a
transport error with a typed socket connection refusal or reset. A gRPC
`Unavailable` reply, a timeout, a wrong pin, a bad acknowledgement, and
local or owner `ResourceExhausted` all leave this automatic abort path
ineligible. If an earlier destination reply refused a valid batch item,
a later destination disconnect leaves the prepare intact. In two-copy
mode, the batch preserves earlier item errors and reports `Unavailable`
for the other valid items. No item receives an acknowledgement in that
case. The three-copy policy requires an operator to abort.

The router compares the exact prepared CONFIG bytes and revision and
confirms the abort by reading the resulting CONFIG. The confirmed abort
keeps the same generation and groups, advances `revision`, and increments
`aborts`. In `quorum-status` it clears `destination`, `weight`, and the
visible `worker_revision`. The old worker claim is fenced by CONFIG. An
already admitted transfer can still finish copying bytes.

The same request can then attempt the write on the original placement
under the active two-copy policy, provided the router still observes
that exact aborted revision. Overlapping writers can confirm the same
abort. A router that already observed the exact successor of the
admitted prepare makes a fresh catalog read without proposing another
mutation. A subsequent prepare or abort invalidates that evidence.
The abort itself supplies no write
acknowledgement. If activation wins or a newer prepare supersedes the
abort before fallback starts, inspect the current route and submit a
fresh write for any object that still needs publication. A stale writer
cannot cancel a later prepare, even if it uses the same ports and weight.
An unconfirmed result calls for a status read before retrying.

## Prepare and grow

1. Use a fresh lab with three local etcd voters on client ports 2379, 2381,
   and 2383, with separate peer ports and data directories. Follow the
   [quorum bootstrap procedure](QUORUM.md#start-a-disposable-cluster) to
   start standard owners on 19101–19103 and set `FORGE` and `CONFIG`.
   Set `PROBE` to the matching `quorum-growth-probe` binary. Build from the
   locked dependency cache if the binaries are missing.

   ```sh
   cargo build --locked --offline --release \
     --manifest-path native/service/Cargo.toml \
     --bin forge-service --example quorum-growth-probe
   ```

   Initialize once against the empty catalog. Start the two routers as
   separate supervised processes. Both must use the same bootstrap file.

   ```sh
   "$FORGE" quorum-init "$CONFIG" 2379,2381,2383 19101,19102,19103
   "$FORGE" quorum-router "$CONFIG" 19000
   "$FORGE" quorum-router "$CONFIG" 19001
   ```

2. Start a fresh standard owner in each of three private directories on
   ports 19104–19106. Set `LAB` to the private lab directory. Run each
   command in its own supervised process and keep the current owners serving.

   ```sh
   "$FORGE" "$LAB/owner-4" 19104
   "$FORGE" "$LAB/owner-5" 19105
   "$FORGE" "$LAB/owner-6" 19106
   ```

   Reopen a previously enrolled owner with `FORGE_REQUIRE_EXISTING_STORE=1`
   and its original directory and port. Use one owner per directory. Keep owner-only
   environment settings out of the router and coordinator processes.

   Use the probe to seed 160 items and verify their bytes, write status,
   and action results through both routers. Confirm `quorum-status` shows
   generation 1, state `active`, and the expected current triple.

   ```sh
   "$PROBE" seed 19000 19001 0 160
   "$PROBE" verify 19000 19001 0 160
   "$FORGE" quorum-status "$CONFIG"
   ```

3. Prepare the exact append. The arguments are the **current** generation,
   the new group's weight, and the ordered destination ports. Preparation
   validates the pinned owners and durably records the destination. It
   leaves the current placement authoritative and enables destination-first
   writes for moving keys. Wait for a successful status read showing
   `copying`, generation 1, the expected weight and destination, and save
   its `revision`. A separate prepare lets you inspect this state or
   exercise router restart before starting the copy. An initial
   `quorum-grow` can also prepare and claim the append in one invocation.

   ```sh
   "$FORGE" quorum-prepare "$CONFIG" 1 1 19104,19105,19106
   "$FORGE" quorum-status "$CONFIG"
   ```

4. Run one supervised copy worker with the same arguments. In another
   terminal, run the traffic probe with a disjoint fixture range. A
   successful traffic run verifies each acknowledgement on the opposite
   router. These manual commands exercise both paths. Use the
   [guest runner](../test/guest/quorum-growth/run.sh) and saved receipts
   when you need evidence that a write completed during copying.

   ```sh
   FORGE_PREFILL_MIB_PER_SECOND=4 \
     "$FORGE" quorum-grow "$CONFIG" 1 1 19104,19105,19106
   ```

   ```sh
   "$PROBE" traffic 19000 19001 160 96
   ```

   While copying, reads use the current placement. See
   [foreground write behavior during owner loss](#foreground-writes-during-owner-loss).
   `QueryWriteStatus` checks the current triple for receipts predating
   prepare. For a moving object published during prepare it also checks
   the destination triple.

5. Confirm completion on the catalog, then audit both routes and the
   physical active copies. A successful cutover advances the generation
   to 2 and clears the prepared destination. Activation requires the
   worker to finish its fenced copy scan, verify the moving destinations
   and confirm the owner identities for the pending placement. The router
   then uses the enrolled acknowledgement policy on the new placement.
   Keep the original bootstrap file. The direct probe records all six
   owner pins and checks each record's three active copies. Compare the
   pins with the committed catalog placement. Restart both routers under
   supervision using the original file and repeat the routed verification.

   ```sh
   "$FORGE" quorum-status "$CONFIG"
   "$PROBE" verify 19000 19001 0 256
   "$PROBE" direct 19101,19102,19103 19104,19105,19106 1 0 256
   ```

## Recover an interrupted append

1. Read `quorum-status` from the intended catalog after any timeout, lost
   response, process exit, or owner loss. It reports `state`, `generation`,
   current `groups`, `destination`, `weight`, the CONFIG modification
   `revision`, `worker_revision`, `aborts`, `acks`, and `repairs`. Use the owners
   and routed probes to check actual data separately from the status. A
   failed status read leaves the outcome unconfirmed. Restore a reachable
   voter majority and try the status read again.

2. If the requested successor is already active, verify its ordered groups
   and pinned copies before treating the append as complete. An exact
   `quorum-grow` retry with the original generation, weight, and ordered
   triple can report `already_committed=true` after rechecking pins. A
   competing append or changed identities requires investigation.

3. If the exact append remains `copying` and `worker_revision` is null, rerun
   the identical `quorum-grow` after checking the current and destination
   owners. Run this command only if preparing the same append again is
   acceptable. A foreground abort can win after the status read and
   before `quorum-grow`, which can create another prepare at the same
   generation. If it has a worker revision, first confirm the previous
   coordinator has stopped and disable any supervisor that could restart
   it. Read status again, then pass its exact **worker revision** to the
   takeover command. The new claim fences the old worker. Copying starts
   another bounded receipt scan and can reverify or redo prior copy work.

   ```sh
   FORGE_PREFILL_MIB_PER_SECOND=4 \
     "$FORGE" quorum-resume "$CONFIG" 1 1 19104,19105,19106 "$WORKER_REVISION"
   ```

4. If a failed destination prevents progress, abort only the exact prepared
   append. Pass the **CONFIG revision** from the latest status for that
   exact prepare. Abort needs the catalog majority and
   can complete with the destination unreachable. It clears the prepare,
   fences the worker, and keeps the current generation active. If cutover
   wins the race, inspect the new active placement. An abort does not undo
   a committed cutover.

   ```sh
   "$FORGE" quorum-abort "$CONFIG" 1 1 19104,19105,19106 "$CONFIG_REVISION"
   "$FORGE" quorum-status "$CONFIG"
   ```

5. After a confirmed foreground or operator abort, reap the old worker
   before starting another. A new attempt uses a fresh prepare against the
   current generation. Check the intended pins and available capacity.
   Any durable repair tickets on the active placement block the new prepare
   until [repair drains](QUORUM.md#observe-and-recover-the-shared-repair-backlog).
   Prepare compares the zero ticket count in the same catalog transaction.
   Preserve the queue and CONFIG.

   Partial target copies can remain and consume capacity. With the intended
   owner pins, a subsequent scan can reuse verified bytes and fill definite
   misses from the current placement. Verify all required copies for that
   attempt. A coordinator's progress or direct owner bytes alone cannot
   establish receipt publication. Once a cutover commits, historical
   source copies may also remain. Reclamation is outside this procedure.

For an ambiguous CAS write response, check the exact digest and size
through a healthy router. For a batch, inspect each item and verify routed
visibility. For ByteStream, query completion and check the expected
committed size. If the receipt is absent or a required copy needs to be
restored, submit the same immutable bytes in a fresh request against the
observed placement. Begin a retried ByteStream upload at offset zero.
Avoid replaying an ambiguous ActionCache update before reading the
authoritative result, since it could overwrite a newer result.

## Verify copies at the destination owners

For the disposable loopback setup above, `quorum-grow` and `quorum-resume`
can opt in to `FORGE_LOCAL_VERIFY=1`. Enable it on all three standard
destination owners before starting the worker. For a fresh lab, start these
in separate supervised processes in place of the destination commands above.

```sh
FORGE_LOCAL_VERIFY=1 "$FORGE" "$LAB/owner-4" 19104
FORGE_LOCAL_VERIFY=1 "$FORGE" "$LAB/owner-5" 19105
FORGE_LOCAL_VERIFY=1 "$FORGE" "$LAB/owner-6" 19106
```

When restarting enrolled owners to change this setting, preserve their
directories and ports and also set `FORGE_REQUIRE_EXISTING_STORE=1`. Set
`FORGE_LOCAL_VERIFY` on each worker invocation. The setting is per process
and is never stored in CONFIG. Run the resume command only after confirming
the prior worker has stopped and reading its exact worker revision as above.

```sh
FORGE_LOCAL_VERIFY=1 FORGE_PREFILL_MIB_PER_SECOND=4 \
  "$FORGE" quorum-grow "$CONFIG" 1 1 19104,19105,19106

FORGE_LOCAL_VERIFY=1 FORGE_PREFILL_MIB_PER_SECOND=4 \
  "$FORGE" quorum-resume "$CONFIG" 1 1 19104,19105,19106 "$WORKER_REVISION"
```

Use a new or still-pending append with at least one moving object to
exercise the verifier. Require a successful scan report with a positive
`moving` count. An `already_committed=true` reply checks membership but
skips the copy scan.

Each destination check asks the pinned owner to freshly verify the full
object against its digest and size in the local store. The worker checks the
owner identity, the compact digest-and-size reply, and successful RPC
completion. The default streams the full payload to the worker for
verification. With either setting, three verified copies are required. A
definite missing copy can trigger a verified ByteStream read from a current
owner, an upload to each missing destination, and verification after each
upload. The worker still streams source payloads when it needs to copy them.

A destination that lacks the verifier, reports corruption, returns an invalid
receipt, has the wrong identity, or cannot be reached prevents the worker
from completing its checks. There is no automatic fallback to streamed
verification for that error. Inspect `quorum-status` with the flag unset
and follow the recovery procedure above. To return to streamed verification,
stop and reap the worker, then retry or take over with the flag unset or `0`.
Keep the setting unset or `0` on routers, init, status, prepare, and abort.
Other values are rejected. This procedure uses standard loopback owners.
In the isolated guest profile, standard owners accept the same setting.
The ten-guest traffic trial enables it on all three destination owners
for both comparison arms. Other guest runs keep it disabled.

### Estimate transfer savings

Both settings charge the same logical bytes at the same configured copy rate,
including when all three destination copies already exist. For example, a
successful scan of an already-copied object of size `B`, with healthy peers
and no retry, streams `3 × B` of destination verification payload by default.
Owner-local verification replaces those three payloads with compact replies.
When copies are missing, source reads and destination uploads still carry
payload. The savings are one object payload per successful destination check
that would have streamed it, including checks after upload. A takeover can
scan the same objects again and incur another round of checks.

`logical_bytes` sums the sizes of moving receipts handled in the successful
scan, once per receipt. Three times that total bounds object payload for one
verification pass over all three replicas, with no retries. It excludes source
reads, uploads, extra attempts and protocol overhead.

The [paired ten-guest trial](../test/guest/quorum-growth/vm/TRAFFIC.md#measured-transfer-cost)
moved 84 of 160 objects, each 128 KiB. With empty targets, the median
of three paired reductions in total control network bytes was 42.6%.
With every target already populated, it was 99.5%. Each arm used the
same 4 MiB/s logical pacing. The bytes include packet overhead across
three links during the copy window. The preloaded setup, final audits,
owner CPU and device activity are outside this comparison. The separate
recovery results below use the original streamed verification path.

## Operational bounds

One append at a time adds one ordered triple with weight 1–256. The profile
supports at most eight groups. The copy worker scans at most 64 receipt rows
per page under both the prepared CONFIG and worker revision fences. It checks
coverage of the receipts present at its scan barrier. Later publications
already require the appropriate destination copies. The copy rate is
`FORGE_PREFILL_MIB_PER_SECOND`, 1–4,096 MiB/s with a default of 64. It
charges logical bytes to the copy worker. Foreground I/O and physical device
costs need separate measurement.

The worker rechecks its claim after pacing when 250 ms have elapsed or
adding the next object would exceed 8 MiB since the last check. A single
larger object can occupy a window by itself, up to 16 MiB. These checks
bound additional logical work. They are neither a wall-clock cancellation
deadline nor a bound on physical I/O across the replicas. A transfer already
admitted can still issue writes after abort or takeover. Stop and reap the
old coordinator before starting a replacement to enforce an aggregate rate
limit. The catalog fences prevent a stale worker from publishing the route.

For a moving write, the destination attempt, any foreground abort
confirmation, and the current-owner work share a five-second window.
The window begins after preflight and, for ByteStream, after buffering and
verifying the upload. Receipt publication can take additional time.
`BatchUpdateBlobs` returns per-item outcomes when it can establish them.
An RPC failure can leave earlier publication pages committed. ByteStream
returns one committed size on success and an RPC error on refusal.
Use the [publication limits](QUORUM.md#publication-and-limits) when sizing
requests and interpreting a refused or ambiguous response.

The [catalog limits](QUORUM.md#publication-and-limits) and per-owner quotas
still apply. Budget space for destination copies, retained source data,
unfinished writes, and both tiers' indexes and logs. A voter outage that
leaves a majority can still interrupt one request. Loss of the majority
prevents safe route changes and publication. Owner and router ports are
fixed for their pinned identities in this loopback profile.

## Observed recovery

The three-copy [ten-guest exercise](../test/guest/quorum-growth/README.md) used six
owners, three etcd 3.7.5 voters and one control guest with two routers.
All guests ran on one physical machine. A first run stopped at a launcher
error. A later trial failed the original combined log budget during voter
shutdown. The harness now measures serving and shutdown output separately.
After a complete warm and cold pass, we strengthened the foreground
progress assertion and repeated both phases.

On the repeat, the first worker placed ID 44 on all three targets. After
its forced stop, the successor took over at worker revision 325 from 324.
The observed foreground operation for ID 160 finished through both routers
while CONFIG was pending. At least one target then reported ID 105 missing.
All three targets subsequently returned its exact bytes before cutover.
The worker covered 160 barrier receipts and scanned 170 including ten
later publications. Of the 160 seeds, 84 moved (11,010,048 logical bytes).

Generation 2 survived a cold boot of every guest with the same bootstrap,
CONFIG revision 418, 256 objects and 256 actions. Both fresh routers
verified every item (512 routes). Direct verification checked 768 active
copies including 128 items placed on the incoming group. The loopback
drill separately verified cancellation with an unavailable destination
and stale abort rejection.

The ten-guest run is historical evidence. A clean checkout provides the
guest programs, assertions and topology. Repeating that run requires an
external launcher and guest images. The original host bridge counted
1,262,004 sends across both phases with no retries or drops. That count
cannot be reproduced independently from this checkout and is excluded
from the verification criteria. It measures neither device I/O nor
network loss across physical hosts.

Sustained growth under contention, independent host loss, storage costs,
and recovery at scale remain open [production gates](PRODUCTION.md).

### Pending destination and voter loss

The [single-guest drill](QUORUM_DRILL.md#pending-destination-loss-and-retry)
verified 21 source copies after reopening the original owner stores and
21 destination copies after retry. On December 25, 2026, the v2
[pending-loss drill](../test/guest/quorum-growth/vm/OUTAGE.md#pending-destination-loss-during-prepare)
passed each order on a separate set of ten persistent Linux ARM64 guests.
Both trials shared one physical host.

In each trial the sixth owner and third voter stopped while the prepare
had no worker claim. With both services down, the first moving upload
aborted the prepare and completed on generation 1. Both routers were
then killed and reopened, and the three original owners served 21 exact
source copies. Owner 6 rejoined on its original volume. The append retry
activated generation 2 while the third voter was still down.

| First acknowledged upload | CONFIG revisions, prepared → aborted → committed | Source copies after router restart | Destination copies after retry | Destination copies after cold reopen |
| --- | --- | ---: | ---: | ---: |
| BatchUpdateBlobs, ID 256 | 5 → 6 → 15 | 21 | 21 | 21 |
| ByteStream, ID 257 | 5 → 6 → 15 | 21 | 21 | 21 |

Each cold audit matched the committed CONFIG, bootstrap and ordered owner
pins. Across both reopened routers, the audit verified 14 exact object
reads, 14 completed upload-status replies and two seed action reads.
All three voters returned, and the catalog had zero outstanding repair
tickets.

The v2 audit matched ten original image files in their assigned slots
across the orderly cold reboot of each trial. Each run also matched nine
guest-written volume receipts and four launcher-observed role transitions
in handshake order. The two captures contained 40 distinct guest boot IDs.
Historical v1 captures have only the guest-written role volume pairs and
the controller's network receipts. See the
[recorded builds and prior launcher failure](../test/guest/quorum-growth/vm/OUTAGE.md#recorded-v2-trials).
An independent-host outage, power interruption and sustained foreground
availability remain open.

## Large quorum append

Use this procedure in a disposable Linux loopback lab with a catalog
created by `quorum-init-large` and the [direct large setup](LARGE_TEAM.md).
Use append-capable binaries for both routers or pool workers and the
coordinator. Fixed-roster binaries cannot participate. Follow the
[installed team procedure](TEAM_CACHE.md#append-a-large-owner-triple)
for the systemd user kit or the [local procedure](LARGE_CLUSTER.md#append-a-triple-while-serving)
for the foreground authority.

The operation adds one fresh dedicated large owner triple per run to the
existing roster and retains the original voters, bootstrap, pins, catalog
and all old owner volumes. The existing profile begins with one or two
triples and is bounded by the placement limit of eight groups; append does
not replace or remove owners. Preserve the immutable bootstrap when
restarting routers or rerunning operator commands.

### Prepare and copy

Use three fresh owner directories and ports distinct from every voter,
current owner and router port. Start the new owners with the same dedicated
large profile flags as the current owners. If the serving routers or pool
use `FORGE_LOCAL_VERIFY=1`, add it to each destination owner before preparing
the append. Example for one target owner (run the same command separately
for each target):

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_LARGE_BLOBS=1 \
  FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  "$FORGE" "$LAB/owner-4" 19104
```

Before prepare, require `quorum-status` to report `state: active`,
`acks: 2` and `repairs: 0`; also confirm the original owners and target
triple answer their pinned profile checks. Nonzero repair debt blocks a new
prepare. `quorum-capacity` and owner filesystem checks are advisory: they do
not reserve target payload space, so actual owner quota or disk refusal must
still fail closed.

```sh
GEN=1
WEIGHT=1
TRIPLE=19104,19105,19106
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-prepare "$CONFIG" "$GEN" "$WEIGHT" "$TRIPLE"
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-status "$CONFIG"
```

`GEN=1` is for the first append from a fresh bootstrap; later runs use the
current generation reported by status.

`quorum-prepare` does not need the coordinator scratch setting. Continue only
after status confirms `state: copying`, the expected destination and weight,
and the exact prepared `revision`. Readers remain on the current placement.
Pending writes require all three copies: stationary objects on the current
triple, and moving objects on the destination triple before the current
triple. Those rules apply while that prepare remains authoritative.

Give the worker a private, existing, empty canonical absolute directory
separate from serving scratch, owner stores and voter state. It holds one
exclusive lease and can reserve one anonymous file up to 128 MiB. The
filesystem must support `O_TMPFILE` and read-only reopen through
`/proc/self/fd`. Set `FORGE_CLUSTER_SPOOL_DIR` on the coordinator's
`quorum-grow` and `quorum-resume` invocations. Leave it unset for
`quorum-prepare`, `quorum-abort` and status checks. Keep
`FORGE_LOCAL_VERIFY` unset on the coordinator and preserve the routers'
own spool paths.

```sh
GROW_SPOOL="$LAB/grow-scratch"
mkdir -m 700 "$GROW_SPOOL"
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_CLUSTER_SPOOL_DIR="$GROW_SPOOL" \
  "$FORGE" quorum-grow "$CONFIG" "$GEN" "$WEIGHT" "$TRIPLE"
```

`quorum-grow` can also prepare and copy in one invocation. After an
interruption, stop and reap the prior coordinator and read status. If
the same prepare is still present, restore any unavailable owner on its
original pinned volume and port in strict mode. Confirm the prepared
CONFIG revision, generation, weight and ordered ports.

If `worker_revision` is `null`, rerun `quorum-grow` with the same arguments
to obtain the first claim. If it is positive, use `quorum-resume` with that
exact claim revision and the same pre-append generation, weight and
triple. The claim revision is separate from the prepared CONFIG revision.
If status is already active, reconcile the observed generation, groups
and abort count before attempting another mutation.

```sh
WORKER_REVISION=REPLACE_WITH_STATUS_VALUE
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_CLUSTER_SPOOL_DIR="$GROW_SPOOL" \
  "$FORGE" quorum-resume "$CONFIG" "$GEN" "$WEIGHT" "$TRIPLE" "$WORKER_REVISION"
```

### Destination loss and rollback

If a copy worker encounters an unavailable destination, a failed
verification or a capacity refusal, it cannot activate the new generation
with that failed proof. Read status after an ambiguous command outcome.
Restore the original pinned destination and resume, or abort the exact
prepare. Abort compares the observed CONFIG `revision`, needs neither
coordinator scratch nor destination contact, and leaves partial target
bytes in place:

```sh
REVISION=REPLACE_WITH_PREPARED_STATUS_REVISION
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-abort "$CONFIG" "$GEN" "$WEIGHT" "$TRIPLE" "$REVISION"
```

A moving sealed ByteStream upload over 16 MiB whose destination wave
fails returns an error before writing to the current triple. That path
leaves the prepare in place. Batch writes and buffered ByteStream writes
can take a different path on a recognized destination disconnect. After
they confirm rollback of the exact prepare, they may continue on the
original placement under the active two-acknowledgement policy. A degraded
acknowledgement then requires a durable repair ticket. A destination loss
alone does not tell you whether CONFIG changed. Read status and retain
the original owner volumes and any partial destination data.

### Cutover and client behavior

The worker verifies moved receipts from its cut. Later publications rely
on proofs fenced to the prepared placement. Stationary writes need only
the current triple. If activation overtakes a sealed upload after three
old-owner acknowledgements, the router can use another old copy when one
source disconnects before sending a response. It shares the original copy
read deadline and verifies all three destination copies. This exception
does not apply while the prepare remains active.

An in-flight request can fail at cutover even after
owner bytes were stored. For an uncertain ByteStream result, query write
status on the current router. That read cannot publish a missing receipt.
If status reports the upload missing, retry the exact immutable object
through the current route.

After a successful run, use `quorum-status` and `quorum-health` to confirm
`active`, one generation advance, the expected ordered groups, a null
`destination` and the expected owner pins. Check `repairs` separately.
Once active, a later degraded write can create debt before the next status
sample. Require drained debt and healthy owners before another append.
Verify exact blob bytes and action results through both routers and after
strict reopen. Action publication still requires three verified copies.
Keep all previous owner data. Append performs no reclamation.

The local Linux fixtures cover real-voter growth, prepared writes and cold
readback, a failed copy worker followed by explicit abort and retry, and
refusals that preserve the catalog. The worker-loss fixture does not cover
every foreground disconnect branch. These checks do not establish
independent-host recovery or availability under sustained load.
