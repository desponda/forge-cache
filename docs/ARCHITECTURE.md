# Architecture

[Trusted local first use](DISPOSABLE_CYCLE.md#trusted-local-first-use-with-a-separate-control-record)
uses a durable single-incarnation record. Remote enrollment remains separate.

[Pod-bound cycle owners](DISPOSABLE_CYCLE.md#bind-a-disposable-volume-to-a-pod-uid)
check the UID and local volume binding before strict typed loopback startup.
Durable fleet enrollment remains outside the owner volume.

A protected shared-large catalog can [sweep one stopped owner](LARGE_VOLUME_REUSE.md)
after receipt retirement. An exclusive audit establishes last references
under a catalog barrier. The durable index loses those references before
a suffix can be trimmed. Strict reopen derives one inward-aligned free
span from authenticated live extents. Buffered objects use the span when
the missing chunks will not fit at the end. Larger staged writes prefer
the span. Each object's missing chunks stay together. A batch using both
regions syncs both before publishing references in the index.
Pinned readers never see a formerly referenced extent overwritten.

The offline [build comparison](CACHE_DIAGNOSIS.md#compare-two-logs-against-one-reference)
weights both cache runs with one local execution log. Only unique matching
actions in all three logs contribute to the paired delta. It retains one
bounded action index per log and releases each log text after indexing.
No price, duration or access history is written to serving metadata.

A [team deployment](TEAM_CACHE.md) gives the client one loopback address.
[Decision 0023](decisions/0023-team-endpoint.md) covers the listener and
metadata admission limits. The [source installer](TEAM_CACHE.md#start-from-source)
uses a user service manager to supervise the roles and a local command
lock to serialize installation and shutdown. It preserves the original
catalog bootstrap on restart and checks the active pool invocation before
reporting readiness. The installer leaves the request path once started.
With the [opt-in data mount](TEAM_CACHE.md#require-an-installed-data-mount),
startup validates the mount before and after compilation. The installed
owner and voter commands each verify and pin the mount before opening
their original files. This check also runs when the user manager starts
a unit directly.

Each role started by the current helper holds a shared lock on the
bootstrap marker until exit. The [stopped copy](TEAM_RESTORE.md)
takes exclusive locks on the root and marker. It covers all voters,
owner volumes and enrollment files together. A trusted external digest
identifies the selected cut. Restoration publishes a new directory
only after verifying every file. [Decision 0026](decisions/0026-stopped-team-copy.md)
explains why reopening still needs a client-level check.

A supervisor binds the socket once. Two independent router processes
accept connections directly on it. Each checks the original bootstrap
identity, reads the shared placement and owns a separate bounded RAM cache.
A worker restart loses its own connections and cached bytes. The other
worker can accept new connections while a replacement starts. When that
worker exits after its replacement peer is ready, the supervisor consumes
any pending announcement before selecting which slot to restart. The
[pool](QUORUM_POOL.md) does not retry ambiguous writes. A supervisor or
host failure still requires separate recovery.

The supervisor and each worker require an explicit match to the catalog's
immutable acknowledgement policy. The [standard three-ack pool](QUORUM_POOL.md#require-three-payload-copies)
uses the same receipt path as a strict standalone router. A new nonempty
blob needs three pinned owner acknowledgements before the metadata quorum
can publish its receipt. One unavailable owner can leave private copies
on the other two. A routed read still requires a receipt and verified bytes.
This mode starts no degraded-write repair task.

Bazel may accept a cached action result long before it downloads the
outputs. A missing dependency detected at lookup can prevent a hit.
After a hit, a later missing blob can fail the build. A router therefore
needs a surviving copy through both operations. The
[deferred download trial](VERIFICATION.md#deferred-bazel-downloads)
stops one owner between them with router RAM disabled. There is no
cross-RPC lease for a client that holds an old action result.

The [shared catalog](QUORUM.md) coordinates independent routers.
Routers share CAS publication receipts, encoded action results and accounting
in a dedicated three-voter etcd cluster. Owners still hold the bytes. New
receipts require all three owners by default and a conditional catalog transaction.
Metadata read pages and publication pages are individually consistent.
[Decision 0018](decisions/0018-shared-catalog.md) explains concurrent writers,
ambiguous commits and usage accounting. For concurrent CAS batch writes,
[one router can commit several sets of receipts together](decisions/0029-batch-publication.md).
At most three [active batch writers](decisions/0038-router-write-admission.md)
per router share the four outbound body slots with other unary calls.
Every request retains its own quota decision and proof of owner writes.
When full, a router can group up to eight queued, distinct fresh
singletons of at most 4 KiB on one initial triple. It obtains one
complete response per responding owner. A stalled pre-dispatch placement
check releases each expired caller while keeping a later caller eligible.
After owner replies, each group waits up to 250 ms for an exclusive
turn in the local publication queue. Each admitted degraded item gets
its own repair obligation in the same transaction as its receipt.

During an [online append](decisions/0019-online-catalog-growth.md) the original
bootstrap remains unchanged. A prepared route requires moving uploads to
reach the next triple first and the current triple second. A worker verifies
the receipts through a fixed count and revision, then conditionally commits
the new placement. An [explicit two-copy policy](decisions/0020-catalog-repair.md)
can admit writes with a missing owner on the active placement. Its catalog
transaction creates or renews a repair ticket with the immutable receipt.
Prepare and the insertion of the first outstanding ticket are mutually
exclusive. The pending placement requires all three owners in each
participating group until activation or abort.

[Owner verification](QUORUM.md#verify-files-without-downloading-them) lets
a shared router check a file dependency at its pinned owner. The owner
verifies the file and returns its digest and size. The router still checks
catalog visibility and placement. This changes where the bytes are read,
leaving receipt, publication and repair obligations in place. The router
still downloads Trees for traversal and source bytes for missing copies.

Without in-place verification, a shared standard router can verify several
small file or log dependencies in one pinned owner call. The action row
and its receipts must be checked against the same active placement. The
router hashes the complete response bytes and rechecks CONFIG before
returning the action. This path uses the initial receipt format, a stable
placement with no pending append or replacement, and files up to 16 KiB.
A batch contains at most 16 dependencies from one owner group. The router
releases the checked bytes after each batch. See the
[small dependency verification trial](VERIFICATION.md#small-action-dependency-verification).

A shared catalog remembers up to sixteen distinct nonempty file
dependencies per successful file-only lookup in a local, direct-mapped
table with 512 slots. Each entry holds the action key, the observed
action revision and a slice of receipt keys. At most 8,192 output keys
occupy the table. A lookup already in flight can keep its own reference
to one slice after replacement. A busy slot is a miss. No counter or
recency write reaches a voter.

On a repeat, the router requests those receipts with the current action
at one linearizable cut. It compares revisions and the exact decoded
dependency set before using the receipt rows. Missing or corrupt matching
rows fail the hit. A changed action drops the stale hint and runs the
usual receipt checks on its new closure. A cold query, a directory
closure and an oversized set also take the ordinary path. An action
update never uses the hint to publish. Even a warm lookup rechecks
receipt seals, usage, retirement marks and owner bytes, with the same
placement fences as the cold path. See [verification](VERIFICATION.md#receipt-queries-for-repeated-actions).

A [lost team volume](decisions/0024-shared-owner-replacement.md) can be
replaced in its original slot in an active two-copy catalog. The CONFIG
transaction installs the new pin and increments the generation before
copying. During reconstruction the two survivors can still accept writes
with repair debt. A worker proves coverage of the affected group against
a receipt cut. Completing the scan preserves outstanding tickets. The
route retains up to 32 changes across the catalog. The first change
requires all route readers to support v2, even after recovery.

For shared-large replacement, verified small survivor data can be grouped
into bounded candidate writes. Each batch is pinned, acknowledged in order
and read back from the candidate before coverage advances. An ambiguous
write is not replayed. See [rebuild write bounds and checks](REBUILD_WRITES.md).

[Historical copies](decisions/0025-team-space-recovery.md) on an older
group have no publication authority after growth. Reclaim requires an
exclusive source, active placement, exact catalog evidence and direct
verification of every current copy. Deleting a local manifest releases
only its last references. Trimming removes a free suffix. A dedicated
owner can also reuse an audited interior gap at its append limit. Both
operations preserve the standard format and the shared receipt table.

A [moving upload](decisions/0022-catalog-foreground-abort.md) in a
two-copy catalog may abandon a prepare on a
confirmed socket refusal or reset at the pending destination. The
router compares the exact CONFIG bytes and revision, then verifies the
canonical aborted route with a fresh catalog read. If another upload
already observed this transition, one revision number on the installed
route allows a second writer to confirm the same outcome without
replaying the mutation. A different transition invalidates this evidence.
Only the restored active route may then admit two acknowledgements
with durable repair debt. [Failure boundaries](QUORUM_GROWTH.md#foreground-writes-during-owner-loss)
describe the cases that still require a retry.

For immutable CAS uploads replayed from sealed scratch on the active
shared-large two-ack route, the router may omit one owner at the local
peer deadline. The local HTTP/2 transport must have received request DATA
from the router, the upload task must have observed no response, and the
router must be able to stop replay between successful scratch reads. The
other two pinned owners must acknowledge the exact upload, and the
catalog must atomically record the receipt and repair obligation under
the admitted placement. Pending placements and action publication
cannot use this upload timeout exception. See the [shared-large operator guide](LARGE_TEAM.md#sealed-uploads-with-a-delayed-owner)
for the response cutoff and recovery procedure.

The [repair worker](decisions/0021-repair-retry-order.md) remembers one
transiently unavailable member per group and checks it first on retry.
A hint changes the order of reads. Each successful pass still verifies
all three pinned members and compares the exact ticket revision at
retirement. An owner with a different identity can reject a pinned
request before returning its capabilities. On that precise refusal, a
shared large router may send one empty discovery request with a three-second
deadline and a 4 KiB response limit. It never adopts the returned pin.
Only a complete large-profile capability reply with a valid different pin
can pause repair admission for the affected group for five seconds.
Every data request still uses the enrolled identity.
The router skips that group's tickets before
pacing and continues with other groups. This local delay expires or
clears when CONFIG changes. The reply provides no evidence to retire
debt or omit a replica from a foreground write.
[Loopback metrics](QUORUM.md#loopback-router-metrics) on
serving routers expose a bounded counter bank for the locally observed
committed groups. Scraping never calls owners or voters. Consult
`quorum-status` for authoritative outstanding debt.

The opt-in `FORGE_LARGE_REPAIR_VERIFY=1` path is limited to the ordinary
durable repair worker for shared-large two-ack objects above 16 MiB, on a
router or pool using `FORGE_LOCAL_VERIFY=1` with every enrolled owner already
enabled. It keeps the complete verified source stream and destination upload.
Only the other-owner check and destination post-write proof use owner-local
verification. The destination proof still rereads the object before ticket
retirement. This [reduces transfer](LARGE_REPAIR_COST.md#measured-transfer).
The owner still performs the full integrity check and durable commit.

[Preferred reads](QUORUM.md#prefer-reads-near-a-router) project an
operator-supplied list of nearby identities onto each pinned catalog
view. A three-bit mask per group breaks ties after transport health.
The router rebuilds masks for appended and replaced volumes. Ordinary
reads retain their fallback set. Mutations still use the same required
owner set. No shared metadata or background probes are added.

Shared large routers can [verify action outputs at the owner](LARGE_TEAM.md#verify-action-dependencies-without-changing-data-transfers).
The setting stays local to serving processes. A hit still needs published
receipts, complete verified file proofs and a final placement revision
check. A router accepts only the enrolled identity and a complete response.
Actual downloads, action publication, CAS presence checks, copy and repair
keep their existing streamed verification. No proof is cached across hits.

The [copy worker](QUORUM_GROWTH.md#verify-copies-at-the-destination-owners)
can request fresh digest verification on the pinned destination owners.
This replaces three complete readbacks with compact replies while leaving
the source read, destination writes, verification count and activation
fences intact. The worker checks the serving identity and terminal RPC
status. It stops on an unsupported verifier or bad proof. A deployment can
keep streamed readback, the default, when the worker must inspect each byte.
[Matched traffic trials](../test/guest/quorum-growth/vm/TRAFFIC.md#measured-transfer-cost)
cover the network tradeoff on one host.

For large artifacts a [dedicated Linux owner](decisions/0017-large-owner.md)
can stage uploads to a private scratch file, verify content before publication
and stream reads with a bounded chunk window. Its distinct index supports
direct service, a [local large cluster](LARGE_CLUSTER.md), or a fresh
[shared catalog](LARGE_TEAM.md). Single-owner proxies and
standard clusters use the 16 MiB limit.

[Exact repeats](LARGE_OBJECTS.md#exact-repeats) use the same two upload
slots. A present digest and size let the owner build the canonical chunk
manifest directly from the upload. Incoming bytes and the resident
manifest, chunks and tail must all pass validation before acknowledgement.
A stale hint fails the write. This avoids both a scratch replay and the
risk of writing temporary payload pages under [I/O pressure](REPEAT_UPLOAD_COST.md).
A new upload still stages because it may need to publish missing chunks.

During final staged admission a dedicated large owner makes a temporary
[committed read view](OWNER_READ_CONCURRENCY.md) available to concurrent
CAS readers and pinned verifiers. The exclusive writer still serializes
publication. A reader takes its revision once and cannot borrow a withdrawn
view through the whole-object flight table.

[Packed replay](PACKED_UPLOADS.md) skips scratch holes and verifies each
chunk before appending a group to the segment.
The same buffer holds at most 64 chunks and 4 MiB. The index cannot
publish the group until the entire payload transaction has synced.

The [Rust service](decisions/0004-rust-reapi.md) runs on one Linux host for trusted local clients. Bazel uses gRPC on loopback, either directly or through a stateless frontend connected to one local storage owner. Both roles use the same binary. The frontend opens no store. [Separate upload limits](decisions/0006-frontend-storage.md#loopback-prototype) keep rejected HTTP/2 request bodies from retaining buffered blobs and read capacity. It sends presence checks to the owner and can [share overlapping singleton reads](decisions/0006-frontend-storage.md#sharing-singleton-batch-reads) before dispatch. The optional HTTP dashboard exposes metadata and aggregate counters, including [upload queue and storage timing](decisions/0004-rust-reapi.md#upload-queue-timing). With owner retention enabled, [replacement counters](decisions/0005-offline-eviction.md#measuring-replacement-under-load) report item outcomes and queue work without acquiring the storage lock. The retaining owner [limits upload grouping](decisions/0005-offline-eviction.md#concurrent-upload-pressure) from the first flush using segment length and committed action bytes. Keep each store in a private directory. See [production requirements](PRODUCTION.md) for the proposed shard layout, replication rules and release gates. The [role decision](decisions/0006-frontend-storage.md) describes how combined and split deployments will share one product.

```mermaid
flowchart TD
  B[Bazel] --> R[REAPI cache and ByteStream]
  R --> S[Rust store]
  S --> M[redb manifests, action results and usage]
  S --> C[Segment of shared SHA-256 chunks]
  M --> I[Optional inventory dashboard]
```

## Observing shared placement

[Quorum health](QUORUM_HEALTH.md) resolves one catalog epoch and probes
every active and prepared owner under a shared two-second deadline.
Each call must match the enrolled identity. A second catalog read samples
repair debt and checks the placement revision. If the revision changed,
discard the observation. Probe responses describe independent instants,
so a healthy report cannot authorize a write or establish payload integrity.

[Quorum capacity](QUORUM_CAPACITY.md) applies the same placement fence
to pinned owner capacity probes. The final linearizable catalog read
returns usage and repair accounting together. Each owner reports its
store quotas and separately sampled filesystem space. Group minima
remain distinct from catalog quota headroom and device-wide capacity.

[Quorum inventory](QUORUM_INVENTORY.md) uses a linearizable cut and
historical etcd ranges under the current placement fence. Cursors retain
no server-side reader. Action pages decode one sealed record at a time
and include each row's exact modification revision. A historical page
cannot reserve that version. [Action retirement](QUORUM_ACTION_RETIRE.md)
compares the selected revision, current placement and usage together.
Removing an action releases its quota in the same transaction. Receipt
coverage, owner copies and outstanding repair obligations stay unchanged.

[Receipt retirement](decisions/0027-receipt-retirement.md) is a separate,
opt-in v3 catalog transition. Its serial changes independently of placement.
A durable mark blocks new references to a bounded set of exact receipts
while an operator scans every committed action closure at one cut.
Withdrawal and accounting commit together. Reads still require an
authorizing receipt, even when an owner or router retains the payload.
An optional offline owner sweep fences delayed acknowledgements before
removing unreferenced local manifests. There is no automatic eviction.

[Protected withdrawal](decisions/0031-protected-withdrawal.md) adds
an optional v4 format for standard two-acknowledgement catalogs. Marked
dependencies now make an action lookup miss. Direct CAS downloads can
still use their receipts. The retirement command confirms the exact
mark, waits 60 seconds and checks it again before scanning actions.
Streaming action lookups recheck CONFIG after the last owner proof,
including before activation. This costs a read on the standard two-copy
path. No hit updates persistent metadata.

[Protected large receipts](LARGE_RECEIPT_PRESSURE.md) use a separate
v5 CONFIG on shared-large two-acknowledgement catalogs. It preserves
placement bytes and carries the serial, withdrawal mode and exact marks.
The catalog fences publication and lookups after owner work, including
already present buffered writes admitted before protection. Verification
of the physical data cannot authorize a stale receipt. A new publication
must satisfy the current placement and mark. Ordinary CAS downloads stay
eligible during grace. See the [upgrade decision](decisions/0033-large-withdrawal.md).
Large owners still have no sweep.

During [receipt turnover](decisions/0027-receipt-retirement.md), a sealed
action payload total of at most 4 MiB allows up to 64 rows per historical
page. Above it the operator requests eight rows. Both plans validate
the entire action set at one revision, including empty ranges and
directory references. Both reconcile count and bytes before clearing
a withdrawal. Public inventory pagination stays the same.

[Pressure planning](QUORUM_TURNOVER.md#plan-a-batch) uses the same
read-only cut as candidate selection. The operator pages through all
receipts, tags exact digest and size pairs with action references and
repair debt, then totals the remaining rows and their logical bytes by
active placement group. A protected row can have both tags. The preview
chooses at most one eligible size per digest. Neither counts nor preview
authorize a withdrawal. Only the later mark and guarded retirement can
free catalog quota. Reusing interior segment space requires a separate
sweep of the stopped owner and a strict reopen with gap reuse enabled.

## Reopening a volume

When configured for [strict reopen](decisions/0014-reopen.md), the serving process requires both existing store files. A standard owner must recover its durable member identity. An authority must recover the committed layout, member identities and matching action-store receipt. The default still supports initializing a new store. After segment I/O failure, a handle stops appending and charges the attempted reservation until reopen. A [full disk drill](VOLUME_RECOVERY.md#full-disk-drill) separates this charge from the visible file length and the committed data boundary.

The [offline K3s lifecycle lab](K3S_REOPEN.md) exercises two isolated layouts using retained local-path claims. The chart rolls one owner forward from initialization to strict reopen. The four-guest fixture replaces the authority and one owner while preserving repair debt and acknowledged blobs. An offline Rust verifier checks the recorded Kubernetes identities and workload reports. The four guests use one physical host. The lab does not change the stock chart or the service's normal request path.

## Disposable shards

The opt-in [mixed-size cycle owner](DISPOSABLE_CYCLE.md) shares bounded
turnover across small CAS objects and ByteStream payloads through 128 MiB.
Its sealed layout, index and typed replica identity isolate it from
ordinary large and standard turnover owners. Retirement commits before
reuse. The owner fences failed replay, and strict reopen audits surviving
state. The rolling edge rechecks action dependencies through pinned owners.
The [append companion](OWNER_ROTATION.md#add-capacity-from-one-admin-host)
uses the sealed layout and service receipts. Only the service can confirm
a candidate's typed identity, capacity and readiness or change a root.

[Dedicated turnover owners](decisions/0050-disposable-turnover.md)
isolate the right to evict behind a distinct CAS identity, index, layout
and RPC pin. Fixed edges and enrolled rolling fleets revalidate output
coverage on every action lookup. Rolling append and replacement require
an exact typed capability and a writable capacity sample from the new
owner. Turnover owners expose that point observation without an inventory
walk. Each owner can retire one verified victim at a time and refill an
aligned gap plus the append tail without copying the live neighbours.

The [Bazel device comparison](BAZEL_BUILD_COST.md) charges the local
action authority and the selected owners to one guest disk. It measures
both complete profiles, including the extra work of publication.

The [one-copy profile](DISPOSABLE_CACHE.md) has one process serving
the public endpoint and owning its action index. It deterministically
routes distinct digests to one standard member each. It has no voters,
repair tickets or spare placements. Startup and capacity inspection
match the ordered port and identity list to a receipt in that index.
Router startup dials owners lazily. Read operations can translate an
opening connection refusal or reset into an affected miss. After response
evidence, faults stay errors.

Proof of an action hit checks its output graph anew. It shares the four
transfer slots with ordinary ByteStream calls. By default a lookup discards
verified file data. With `FORGE_LOCAL_VERIFY=1` a pinned owner can instead
check a file and return its exact digest and size. The router requires one
receipt, a matching pin and successful completion within the same bounded
walk. Only absence allows fallback. Tree expansion, publication and filling
a [download window](decisions/0039-action-handoff.md) still require bytes.
A window holds a complete small closure in RAM for five seconds for batch
and ByteStream downloads. A new action lookup always checks storage, even
when the file is already held. Each distinct batch miss goes to storage once
per request. A range miss verifies the full object and retains the requested
slice. The permit follows the returned bytes.

One-copy routers and edges can also use a
[process-local recency cache](ROUTER_RAM.md#disposable-one-copy-router-and-edge).
Only verified public CAS reads can populate it. Downloads consult the
action window before the recency cache or owner. The two budgets remain
independent. Neither store participates in presence, upload status,
mutations, or fresh action proofs. ByteStream permits follow the last
slice and recency-backed batch hits copy each distinct item once. Both
options default off and verified bytes can outlive their owner.
A cold coalesced live read captures one routing view for its entire
proof. Its sharing key includes every eligible pinned source in order,
so changing even the oldest eligible pin prevents sharing a pending fill.

[Decision 0035](decisions/0035-disposable-shards.md) covers costs,
loss after a hit and fixed shard assignment.

[Offline replacement](decisions/0037-disposable-replacement.md) preserves
every slot and port. It changes one pin in a checksummed roster. The action
index records the exact successor before the rename and accepts it only
after a directory sync. A restart can recover either side of an interrupted
change. Existing actions still have to prove their complete outputs.
No payload moves during replacement.

[Decision 0040](decisions/0040-disposable-action-shards.md) adds a
separate static layout for multiple disposable edges. Each edge resolves
one record shard by action digest and one CAS owner per output digest.
The record store checks the pinned layout. The edge proves the output
closure after the record lookup releases the index. Each edge can opt in
to fresh file proofs on the CAS owners. The action shard returns only the
stored record and closure. The two placements
can use different shard counts. Neither uses a shared quota counter.
[Action turnover](decisions/0054-action-turnover.md) gives each record
shard an optional local bound. The shard removes verified victims in
the same durable transaction as a new record. A read only sets a bit
in RAM. The CAS owner sees no eviction request.

[Ordinary live roots](decisions/0044-edge-growth.md) support one
CAS append on a standard or large layout. Two local file locks coordinate edges
using the same directory. In a [fleet](DISPOSABLE_FLEET.md) the operator
transfers placement reports between two to eight independent directories. Every
member must have adopted dual reads before any switches its writes.
A prepared edge can read an active edge's writes and vice versa. A moved
digest has one alternate read destination. Each RPC captures one pinned
route snapshot in RAM without opening the state directory. Both views
share admission limits. The action map and its pinned stores stay fixed.

The [large one-copy layout](decisions/0045-disposable-large.md) binds its
profile into the map and action shard bindings. A [live append](DISPOSABLE_LARGE.md#add-capacity-while-serving)
uses the original map digest to select the same profile on every new
owner. Prepare and activation require each added owner to pass both a
capability check and a writable inventory check. Each edge leases a private spool bounded to
two files and 256 MiB. The optional large download window reserves at
most one of those files while proving a hit. It publishes the entire
closure only after fresh proof and the final placement check. A retained
read uses the same per-block verification and holds the scratch
reservation through its final response slice. On ordinary roots a moved digest has at most two
typed owner pins. Rolling roots can retain more eligible pins after
successive additions. Opening misses can try earlier owners, one at a
time, within the same transfer budget and deadline. The edge seals a ByteStream
upload before choosing its single write destination. It checks the
complete owner reply and terminal status
before serving a range. By default, file proofs stream and discard payload bytes.
Directory proofs keep a bounded Tree to expand the closure. A confirmed
absence or opening disconnect can yield a miss. Wrong pins, integrity
failures and errors after positive response evidence remain errors.
An action hit leaves the following download exposed to owner loss.

A [rolling fleet](decisions/0048-rolling-cas.md) on a standard or large layout supports
[repeated additions](decisions/0052-repeated-growth.md) and a
[wide roster](decisions/0053-wide-rolling-cas.md) up to 1,024 CAS
owners. Each digest still has a single write destination. An extra
64 KiB per expanded routing view through eight slots records all eligible read slots across
successive additions. Above eight a 256 KiB table keeps only the current
writer and one alternate per bucket. A lookup tries the primary first. Eligible misses
can continue to earlier homes under the original deadline. A root can
also replace one fenced slot at a time. Each group keeps one
bounded roster with its parent digest and phase. The lowest enrolled
root selects the next roster. The
[fenced replacement companion](OWNER_ROTATION.md#replace-one-fenced-owner-from-one-admin-host)
seals the full predecessor and one slot substitution before the first
mutation. It continues a partial cut from the original roots’ receipts.
The operator supplies the external fence and keeps it in place. The
[convergence companion](OWNER_ROTATION.md#converge-in-one-invocation)
uses one durable operation directory to chain verified append
receipts while the operator serializes fleet mutations. Its
[progress query](OWNER_ROTATION.md#inspect-convergence-progress) compares live
root receipts with the journal without publishing evidence or advancing
placement. The [lookup forecast](OWNER_ROTATION.md#forecast-lookup-eligibility)
replays the same width history for at most two hypothetical appends and
reports bucket counts without contacting storage owners. No data is copied. Prepared frontends
read the replacement in every historical placement and refuse writes to the
changing slot. After all groups have adopted this view, activation can
enable writes one group at a time. Once the first upload frame identifies
a blocked slot the edge refuses the write before allocating the body.
It checks the slot again at dispatch, after verifying the buffered or
spooled upload. Large rosters keep the typed owner pin on all read routes
and require writable large inventory on each candidate. When a dependency
check completes, the edge checks that its possible sources remain eligible with the
same pins.
This does not protect the time between a hit and the client's downloads.

The [cluster trial](TRY_ROLLING.md) observes the change from outside
the control plane. Its optional readers check a separate action and
three payloads through each frontend. Device accounting runs separately
so probe traffic does not inflate the measured build windows.

## Static cluster mode

The [replacement preflight](MAINTENANCE_COMMANDS.md#live-replacement-preflight) checks
the live local authority against the committed map and merges one index page
from each surviving pinned owner. It makes no placement change. Standard
two-ack authorities can [replace one owner while serving](REPLACE_LIVE.md).
The offline rebuild remains available for stopped clusters.

The optional [guest lab](GUEST_DISKS.md) assigns up to four ordered triples of private point-to-point links to isolated test VMs. One router owns action metadata, membership and repair debt on its own volume. Each owner has its own ext4 filesystem. The owner port selects a fixed link, and restart checks enforce the committed layout and pinned identities. The ordinary service listeners bind loopback. The explicit guest topology supports the [fixed-placement scale sweep](GUEST_SCALE.md) and [live append with direct replica audit](GUEST_EXPANSION.md). Its address checks assume trusted links and all guests share a physical failure domain.

[Repair scheduling](decisions/0013-repair-completion.md#progress-past-a-connected-stall) uses one paced job in the normal path. After a job runs for 100 ms, the worker can also pace and process work from one ready group on the same page. At most two repairs run at once, in different groups. A page with no eligible second group or spare transfer capacity waits for the active job.

[Repair admission](decisions/0013-repair-completion.md#foreground-transfer-admission) takes one of four shared transfer slots only when at least two are free. The worker never queues behind uploads. [Mirror counters](MIRROR_METRICS.md) distinguish capacity deferrals from failed attempts.

[Repair recovery](decisions/0013-repair-completion.md) retains one verified payload per job. The worker retires verified obligations in an immediate transaction at page end. The stall path also commits verified work when it starts and finishes assisting another group. Foreground writes still record obligations before acknowledging.

The authority can [ask trusted owners to verify action dependencies and secondary repair copies](decisions/0011-owner-verification.md) in place. Each successful check covers one exact digest and length for one operation. The authority still owns mutable action state. Data reads and the first healthy repair source continue to verify received bytes. Automatic repair uses a fresh owner check after each write. Explicit maintenance always streams.

A [streaming router](ROUTER_MEMORY.md) hashes the full cold response while retaining the requested interval and up to 256 block digests. Each replica attempt starts fresh. Only clean EOF with exact length and digest publishes a proof. Action dependency checks consume the complete stream with zero retained output bytes.

[Live edges](decisions/0016-live-edges.md) lease the placement only for direct immutable reads. Writes and authoritative checks use a pinned delegate. The publisher stops new leases, drains previous ones and leaves a local read confirmation after the database receipt commits. A previously idle edge can read across multiple confirmed appends even during an authority restart.

[Static cluster edges](EDGE.md#static-edges) share the placement lock through shutdown. A same-UID local status socket confirms an enrolled authority at startup. Action RPCs carry a pin binding directory device and inode, port, base placement, generation and ordered membership. Edges default to three CAS acknowledgements. [Opt-in degraded edges](decisions/0012-edge-repair.md) synchronously record missing copies at the existing authority. No edge keeps its own ledger. A stopped authority prevents action service, degraded confirmations and new edge starts.

The [local replacement recovery format](decisions/online-replacement-readiness.md#gate-before-starting-replacement-on-a-running-authority)
wraps the predecessor in an authority-only membership envelope. It keeps
direct readers fenced across authority loss while strict two-ack reopen
restores the exact operation and leaves the retired slot masked. The copy bridge sends new writes to the fresh volume and both survivors.
Publication waits for the survivor, repair and action walks and for admitted
mutations to finish. Cold reopen matches the exact prepared successor or
keeps the predecessor masked. A retired generation cannot clear current debt.

The [live append protocol](decisions/0015-live-growth.md) switches per-RPC routing snapshots while retaining one action store and shared transport limits. While publication remains possible, a moving write must reach the entire new triple before the old group. In two-copy mode a transient destination failure can cancel publication and leave the existing group serving. [Background repair](decisions/0015-live-growth.md#degraded-writes-and-repair) follows generation changes and verifies its authority to retire debt under the publication lock. A bounded copy walk and action dependency audit run behind this write barrier. One durable pending receipt binds the prior layout to its exact successor. A strict restart can [follow the committed map](LIVE_GROWTH.md#restart-without-changing-the-command) without an operator changing the shard count during the rollout.

The [background copy](LIVE_PACING.md) shares one rate budget across source groups. It yields while writers are active and can overlap two writes to distinct new owners using one verified payload. A saturated transfer or upload pool falls back to serial work with a bounded wait. Busy live inventory reads retry only the contended owner and keep the original cursor and deadline. Action dependencies retain the stricter transfer reserve. Neither pacing nor a partial write changes the publication barrier.

Growth reuses [immutable presence views](decisions/0008-weighted-growth.md#reuse-immutable-metadata-views-during-growth) for the lifetime of stopped source scans and within individual live prefill pages. The destination verification pass still reads and verifies the payload.

Live prefill and stopped growth share [CDC preparation](decisions/0008-weighted-growth.md#replica-preparation) across the three incoming stores. The input bytes stay immutable until all three writes finish. Every destination independently checks its existing payloads, capacity and durable commit.

During stopped growth the [mandatory target scan](GROWTH_ACTIONS.md) verifies every destination payload once. The resulting immutable store references support exact size and digest lookups for moved dependencies without a second payload pass. All three indexes must agree. The result cannot survive a store reopen or another growth command.

With `FORGE_CLUSTER_PARALLEL=1`, the router can overlap three writes of the same verified ByteStream upload and three calls for a status or presence lookup. Each kind has one router-wide gate and two extra outbound permits. For FindMissingBlobs only, the lookup gate can reserve a second triple from three additional permits. The router considers consecutive nonempty groups together, accepts results in placement order and returns missing digests in original request order. A busy gate or unavailable extra capacity selects serial dispatch before the first call. Calls already dispatched are never replayed by the wave. A batch read may use the same lookup gate to overlap two groups, each with a single active replica call. It charges the common unary pool. Identical digest and length pairs within the request share a verified outcome. Responses retain their original positions. Batch updates retain their serial per-item filtering. In parallel mode each admitted batch update has one 100 ms window to wait for a shared unary slot across all groups and members. It acquires the slot before copying payload. See [replica limits and failure handling](REPLICA_BOUNDS.md).

After a per-item capacity refusal, a [retaining store](REFILL_COST.md) can reuse immutable input slices and chunk hashes from its demand calculation. The input is bounded to 4 MiB and at most 256 ordered chunks. Recheck the whole object, gap, residency and reused data after victim removal. A filesystem error never qualifies as a capacity refusal. No index decision survives eviction.

[Physical reuse](PHYSICAL_REUSE.md) and [index allocation](INDEX_COST.md) measure how owner-local deduplication affects capacity. A placement catalog would require its own publication and recovery protocol. These experiments leave production placement unchanged.

[Live prefill](decisions/0008-weighted-growth.md#defer-a-temporarily-unavailable-source) optionally defers one unavailable source per group per command. The serving placement stays fixed until offline reconciliation and publication.

A [cluster router](decisions/0007-sharded-mirrors.md) can instead distribute immutable CAS traffic across up to eight groups of three local owners. A [64 KiB placement table](decisions/0008-weighted-growth.md) selects one group per digest. An append moves only partitions assigned to the incoming triple. Optional [live prefill](VERIFICATION.md#live-prefill) copies verified blobs before the router stops. Offline reconciliation still checks the entire source union and every destination payload. By default the router requires three write acknowledgements. On a trusted single host, `FORGE_MIRROR_ACKS=2` opts into two healthy write acknowledgements while tolerating one unavailable owner per shard. Before a degraded immutable write succeeds, the router persists a missing-replica repair obligation. A background worker retries until all copies are checked. Rotation distributes verified reads. The router and its local action authority remain single points of failure. The router can return any verified copy on reads. Its local action directory holds the placement map and mutable action results. Cross-shard publication verifies each dependency according to the [replication policy](decisions/0009-rolling-restarts.md). Replicas run without retention. Restart with the same directories and ports. Standard owners persist a random identity in their index. The router pins the identities in a checksummed generation and addresses each RPC to a specific store. Offline replacement copies both survivors into a fresh store and publishes a new generation under the placement lock. See [failure and repair checks](VERIFICATION.md#sharded-mirrors).

## Independent receipt accounting

An optional [fresh catalog](decisions/0036-striped-receipts.md) divides
the 65,536 receipt credits into eight transferable limits. The exact
rows used by a publication replace its global usage compare. The status
command exposes lane counts and revisions. A complete snapshot still
reads all eight counters, including on point lookups. The standard
single-counter format remains the default.

## Publication and reads

For [directory results](DIRECTORY_OUTPUTS.md) the publisher authenticates
each Tree descriptor before deriving file dependencies. A result advertising
a separate root also requires every exact Directory record in CAS. The
expanded count, encoded bytes and unique dependency bytes have separate
limits. Shared subtrees consume expansion budget at each use. A hit requires
the complete closure on a verified read. Router RAM cannot prove a live
replica or a shared catalog receipt.

The action record stores a checksummed, sorted dependency list so eviction,
growth and repair see the same dependencies after restart. The first local
directory publication commits its member format marker, action and quota
together. Shared catalog readers distinguish the new row version before
replacement. File-only actions retain their encoding.

When a cold slice omits at least 1 MiB, the Store authenticates the object in [bounded windows](COLD_RSS.md) and retains only the slice. Stopped growth and rebuild use fresh verification for payload checks that need no output. A full read can [reuse identical extents](REPEAT_EXTENT.md) within the current call.

For a large ByteStream read the owner authenticates the whole object
before opening a response, even for a range. The verification worker owns
one storage slot and one transfer permit. Cancellation can abort the
worker before it starts. A worker already waiting on the store read lock
keeps both charges until it acquires the lock and exits on cancellation.
Once scanning, it checks caller interest during the manifest walk, before
each extent run, and before hashing each occurrence of a repeated extent.
An interrupted scan yields no reader. For ranges through 128 KiB, the
owner retains the requested slice from that scan. Its transfer permit
follows the response and the last slice that shares the captured bytes.
Larger responses keep the transfer permit and revalidate delivered
chunks. A cancelled or expired body aborts a queued chunk read. Running
positional I/O keeps its charge until it returns.

The large router fetches a complete copy into one bounded scratch
reservation and checks the digest, length and successful terminal owner
status before opening its client response. A failed owner fetch can fall
back to another pinned owner within the original read deadline. Local
scratch errors stop the request. The downstream deadline releases the
replay source even if send credit runs out. Once replay starts, a
failed response requires a fresh client read.

During a [large-cluster append](LARGE_CLUSTER.md#append-a-triple-while-serving),
one local action authority pages the pinned inventories enabled by
`FORGE_LARGE_INVENTORY=1`. Moving writes reach all three destination
owners before reaching the original triple. Large foreground transfers
and the copy share two reservations of up to 128 MiB each in the
authority's private, absolute `FORGE_CLUSTER_SPOOL_DIR`.
The authority checks destination bytes and action dependencies before
publishing the next membership and action receipt. Membership and owner
RPC pins bind the large profile. Strict reopen uses the full committed
list in order. A supervised authority reopens its initial triple and checks
the appended members against the committed placement. The supervisor
holds an exclusive scratch directory lease before provisioning stores.
It passes the same open file description across exec to the router,
which checks the directory identity before reserving anonymous files.
External supervisors still own any additional triples.

The 128 MiB limit applies to ByteStream and to individual output files
in [large authority action results](decisions/0028-large-action-files.md).
Publication streams all required copies. By default a lookup also streams
one readable copy of each dependency. With [owner verification](LARGE_ROUTER.md#opt-in-to-action-dependency-verification)
enabled on the dedicated owners and authority, a lookup asks a pinned
owner to read and authenticate each file in place. The response contains
the digest and size. Tree descriptors still cross the network for decoding.
This saves transfer and a second hash at the router. It retains the cost
of a full read at the owner and requires a separate read for a download.

A result can reference 192 MiB of distinct dependencies with a 64 MiB
sublimit for distinct log blobs. Batch calls retain the 3 MiB aggregate
limit. Direct owners and standard authorities keep the 64 MiB dependency
budget. Edges remain unsupported for large objects.

The [large catalog](LARGE_TEAM.md) starts with three voters, one or
two dedicated owner triples and two acknowledgements. Each router has its
own two-file scratch allowance of 256 MiB. A pool leases separate
directories for its two workers. A degraded CAS acknowledgement commits
its receipt and repair ticket together. Repair retires the ticket only
after verifying all three pinned copies. By default action publication
checks all three copies of every dependency. A local shared large router
may [accept a file-only update during one disconnect](decisions/0032-degraded-file-actions.md).
Both surviving copies must pass full reads for every affected file. The
repair transaction compares the existing receipt and renews its ticket
under the same placement before the action transaction can commit.
Prepared placements, rebuilds and directory closures stay strict.
The `quorum-init-large` bootstrap records the initial placement. Each
[online expansion](QUORUM_GROWTH.md#large-quorum-append) can add one
weighted triple up to eight groups. The catalog stores the current and
pending placements. Routers keep reading the current placement until a
conditional switch. During a prepare, writes that move must finish on
the destination before the current group. With the prepare still active,
both groups require three copies. The copy worker holds one exclusive
scratch file of at most 128 MiB and verifies moved content before
activation. If the route changes after three acknowledgements, a publisher
may need a copy from the previous placement. Once the new two-acknowledgement
route is active, a sealed transfer may skip one former source on a local
connection loss before response headers. Source selection shares a deadline
and a transfer slot. A partial response, bad digest, identity error or
application refusal cannot authorize this fallback. The destination still
requires all three verified copies. The local large authority uses a
different membership format.

A Debian ARM64/ext4 Bazel trial verified four
remote hits for a 128 MiB file and 31-byte companion across two routers,
one stopped owner, and strict owner-store reopen with the original voters
still running. The trial used one VM on one physical host.

The opt-in [large guest harness](../test/guest/quorum-growth/vm/dual/large/README.md)
runs the pool behind fixed private relays and caps the lab at two triples.
The guest commands explicitly select the large profile. A profile mismatch
stops the command. This lab wiring does not change the ordinary service
or enable independent-host deployment.

Serving and stopped-owner survivor probes share the owner-port address
resolver. Reclaim and sweep pair each survivor port with the pin from the
selected CONFIG epoch. Ordinary commands resolve to loopback, and the
explicit guest profile accepts only its fixed links. The maintenance
commands have no guest invocation.

In the [same-disk repair trial](VERIFICATION.md#rejoin-during-an-upload-and-repair-trial),
the host waits for two partial client responses before stopping one
storage VM. It closes both routes, verifies the repair record from an
upload to the two survivors and restarts only the stopped guest. The
Linux guest build exposes the identity loaded on strict reopen. Both
routes stay closed until that identity matches the original pin and
the guest reports a fresh boot on the same disk. Rejoin requires no
placement change. In the [Bazel variant](VERIFICATION.md#bazel-during-live-repair),
the controller also requires a fresh, upload-disabled hit before
authorizing restart. A blank replacement volume follows a different path.

A [large owner rebuild](QUORUM_REPLACE.md#replace-a-large-owner) preserves
placement weights and the port of the lost volume. The coordinator checks
the two surviving identities and the empty replacement, then changes
the enrolled identity in a version 2 catalog record. All routers must
understand that format before selection. A resumed worker takes a fresh
cut and checks copies already on the replacement. A completion report
covers the selected receipts. New repair obligations can still be pending.
For objects above 16 MiB, both routers may be repairing the same missing
copy when a rebuild tries to upload it. If the owner refuses staging as
busy, the worker spends its existing readback budget on up to six checks
of that pin. Only a clean absence allows another check. A complete verified
read counts as coverage without adding to the worker's restored count.
The worker never replays that upload or retires the routers' repair row.
See the [volume lifetime decision](decisions/0030-replaceable-data-volumes.md)
for placement, replacement history and the remaining host-loss gate.
The [installed procedure](TEAM_CACHE.md#replace-a-lost-installed-large-owner)
uses the same route change. Preparing an empty directory does not enroll
its identity. Rollback to the original pin is available only before
selection. The source launcher waits for current owner invocations on a
cold large restart and checks the pool against the committed catalog.

With [two acknowledgements](LARGE_REPAIR.md) the local authority can
accept a write after a locally observed owner disconnect. It durably records
the exact digest and length before replying. A large sealed transfer must
not have begun replay to that owner. A missing third reply alone cannot
justify success. When a peer is absent, a presence check for two copies
also requires a matching repair row. Publishing an action still verifies
all three copies of its output closure.

Repair shares the scratch pool, uses at most one reservation at a time
and verifies all three copies before retiring the row. A live append
requires an empty repair ledger. The authority excludes new repair rows
while installing the bridge and copying, auditing and publishing the next
placement. An aborted transition restores the previous policy. A committed
transition enables two acknowledgements for the new generation. Repair
insertion and retirement check the placement receipt while holding the
writer lock, including work that outlives a cancelled request.

Standard owners hash each complete buffered ByteStream upload in its bounded
storage worker before taking the writer lock. Admission still checks the disk
reserve and verifies existing payload under exclusive ownership. An uncontended
upload takes the writer directly. Under contention an elected caller drains the
FIFO, selecting a consecutive prefix of the same request kind. Batch requests
and streams never share a publication transaction. Each queued stream holds one
of four shared ByteStream transfer slots and one of eight storage-worker slots
until its storage work returns. The transfer pool can hold up to 16 waiters for
at most two seconds before reading upload messages.

The [direct mapping owner](CHUNK_MAPPING.md) uses a dedicated index and
serves REAPI 2.13 mapping RPCs for the default instance and SHA-256, up to
16 MiB per parent. Mapping RPCs are direct-only and the dedicated volume is
ineligible for placement and retention. GetChunkMapping verifies the parent
and commits missing chunk aliases before streaming their digests.
RegisterChunkMapping uses the first frame's header and retains at most 4,096
ordered source digests. After clean EOF, the storage worker verifies the source
bytes and assembled parent under the writer lock. It reuses verified extents or syncs new extents before
committing the canonical manifest and usage. The acknowledgement follows the
commit or a verified repeat of an existing parent.

Mapping RPCs share the four transfer slots and 16 bounded waiters with
ByteStream. Registration acquires its transfer before polling frames and
keeps it through blocking storage work. Queued registrations use no unary
permit. Alias publication can grow the index without appending payload.
Offline standard-owner maintenance opens a different format. The operator
must keep the mapping profile enabled to reopen its volume.

The owner can group two to four complete, digest-verified, nonempty streams
totaling at most 3 MiB. This path requires the standard store format without
live ownership tracking, retention or an advisory free-space reserve. Each
object digest and each chunk must be absent from the current index. The prefix
must fit the byte, object and reference budgets without counting savings from
sharing between requests. A retaining owner, scratch-backed uploads and
buffered uploads over 3 MiB use their existing direct admission paths. See
[fresh upload evidence](FRESH_UPLOADS.md).

An ineligible prefix falls back to singleton admission. Its unstarted suffix
returns to the head in FIFO order and retains singleton admission even if a
caller cancels or newer work arrives. Each completed caller can receive its own
result while the next admission is blocked. Cancellation can skip a job before
admission. An eligible group syncs all appended bytes before one immediate redb
commit and reports success only after that commit. A storage failure in the
group returns an error without an automatic singleton retry. An uncertain index
commit fences the owner and requires exclusive reopen to establish the recovered
state. A lost reply can leave committed data, so verify publication before
retrying. Follow [index sync recovery](VERIFICATION.md#index-sync-failures).

- **CAS.** Validate the instance, SHA-256 digest, size and request limits. Split each object into [Gear CDC chunks](decisions/0001-native-cdc.md) of 16 to 256 KiB, allowing a short final chunk. Preserve order and repeated references. Internal chunking leaves the whole-object identity unchanged.
- **Publication.** Both roles require a clean end of the gRPC request before forwarding a write or admitting it locally. Cancellation after that point can leave the outcome unknown. Verify shared chunks and sync new payloads before publishing locations, ordered manifests and usage in one redb transaction. A failed admission can leave an unpublished suffix. It still consumes capacity.
- **Reads.** Check chunk lengths and digests on every retrieval. For a multi-chunk object, verify the whole digest on the first read. A bounded volatile cache can reuse that proof for the same object, ordered chunk digests and lengths. [Verified ranges](decisions/0010-verified-ranges.md) check overlapping chunks at the owner and aligned blocks at the cluster router. Concurrent whole ByteStream reads in one server can [share a verified buffer](decisions/0004-rust-reapi.md#sharing-concurrent-reads) for the same object. Reads never move payload to extend its lifetime. Both roles use one ByteStream range calculation and frame size. The read source owns its transfer slot through completion, error, cancellation or expiry. A deadline task releases that source even when HTTP/2 stops polling the body. The owner allows 30 seconds for the response body. The optional frontend allows 25 seconds including the owner lookup. It [bounds unfinished Read requests](decisions/0006-frontend-storage.md#loopback-prototype) to eight independently of the four active transfers.
- **Action cache.** Store encoded results inline in redb. The lookup key identifies the action. A separate checksum binds the key to the result. Verify file and log dependencies before publishing or serving a result. A hit does not pin later downloads.
- **Inventory.** The [local dashboard](decisions/0004-rust-reapi.md#local-inventory) pages through CAS and action metadata at one redb revision. It splits the committed segment extent into indexed chunks and interior gaps. Both exclude unpublished tails. It cannot establish payload health or physical disk usage.

## Capacity and recovery

[Device accounting](DEVICE_IO.md) runs offline. The economics report
uses matched whole-device snapshots. The optional [Bazel trial](BAZEL_DEVICE_IO.md)
keeps separate per-volume build and between-build windows through
withdrawal and replacement. Counters never enter serving metadata.

Both server roles [admit requests before protobuf decoding](decisions/0004-rust-reapi.md#transport-admission). Eight unary calls and eight ByteStream reads can hold response buffers independently per process. An exhausted pool returns RESOURCE_EXHAUSTED. Each response holds one permit until both the producing body and all queued data slices finish. The wrapper releases its own reference on trailers, end of stream or error, even if the transport keeps the wrapper alive. An outstanding data slice keeps its reference and remains subject to drain enforcement. If response bytes or a body remain charged for 45 seconds, a periodic check closes the whole connection. Other RPCs multiplexed on it can also fail. Check publication before retrying a write. ByteStream writes use transfer admission before polling upload messages. The frontend also [charges outgoing unary bodies](decisions/0006-frontend-storage.md#loopback-prototype) against its four owner calls until both the client call and retained request data are released. If a unary, Read or upload permit remains charged for 45 seconds from dispatch, the frontend retires the shared owner channel. This can interrupt other calls. It never replays writes.

The byte budget covers segment length plus live encoded action bytes. Separate limits bound objects and ordered references. Each action consumes a slot in both limits. Writes that need more than the remaining budget fail. Allow additional space for the index, pinned revisions and temporary files.

Stop the service before [offline maintenance](decisions/0005-offline-eviction.md). Eviction removes a selected manifest, its last-owner chunks and dependent actions together. Trimming removes only an audited unpublished suffix. Bounded compaction can move live tail chunks into sufficiently large interior gaps. Optional [live reference counts](decisions/0005-offline-eviction.md#live-ownership-inspection) bind the digest and length at each tracked chunk end and describe one blob at a time, including which bytes are exclusive and how many action results refer to it. The Rust library can [reclaim a selected tail](decisions/0005-offline-eviction.md#reclaiming-a-selected-tail-in-an-open-store) under exclusive ownership. It can [free an interior span](decisions/0005-offline-eviction.md#reclaiming-an-interior-span-in-an-open-store) by removing a selected blob without action dependents after verifying its exclusive chunks. An explicit library call can also [reuse an audited gap](decisions/0005-offline-eviction.md#direct-gap-reuse) for up to 64 new chunks totaling at most 4 MiB in one upload without moving live data. [Bounded replacement](decisions/0005-offline-eviction.md#bounded-replacement) can try four caller-selected candidates and remove at most one blob after accounting for lost sharing. The [coalescing variant](decisions/0005-offline-eviction.md#joining-adjacent-free-blocks) also considers adjacent whole blocks from the remembered gap. Removal and refill commit separately. An opt-in [retaining store](decisions/0005-offline-eviction.md#volatile-victim-selection) uses FIFO or one volatile bit per blob for second chance. A pressured put inspects at most eight queue entries and offers at most four distinct cold victims. The owner defaults to rejection at capacity. [Opt-in retention](decisions/0005-offline-eviction.md#opt-in-owner-retention) can remove one unpinned CAS object per ByteStream upload or grouped batch flush.

## Test fixtures and historical reference

- The retired [Node reference](BOUNDED.md) served HTTP and gRPC over synchronous SQLite. Its measurements cover that format and admission policy.
- The earlier [Rust HTTP fixture](decisions/0002-native-cas.md) uses a SQLite manifest and a separate segment. It tests CAS placement and [concurrent readers](decisions/0003-read-path.md). Keep the formats in separate directories.
- The [portable Bazel HTTP fixture](VERIFICATION.md#bazel-smoke) serves bounded in-memory CAS and AC over loopback for test runs. It validates action dependencies before a lookup succeeds and has no persistent format.

## Linux segment contract

[Linux ARM64 builds](ARM_OWNER.md) enable runtime CPU selection in the
existing digest library. The storage crate and service make the same choice
even when built separately. The CPU path changes neither the segment format
nor the obligation to verify the bytes on every full owner read.

The Rust [segment](../native/src/segment.rs) has a byte cap and an exclusive
advisory file lock. Protect the file and its parent from replacement. Creation
and reopening recover the length under lock and sync the file and its containing
directory. Store creation syncs that directory again after initializing the
index.

`append_slices` still writes one group of up to 64 chunks and 4 MiB and syncs
before returning. Buffered and staged owner admission can write several such
groups in one [append transaction](../native/src/segment/append.rs). The segment
API caps the transaction at 128 MiB. It reserves the full extent before the
first write and returns the starting offset after one final
[data sync](https://man7.org/linux/man-pages/man2/fsync.2.html). An admission
with no new payload needs no append sync. The service commits new chunk
locations, manifests and accounting in redb before acknowledging the write.

A segment reader holds the lock and captures the end at creation. Its public read verifies ranges within that boundary. The SQLite fixture can also resolve later extents through committed manifests and a fresh file-length check. Reclamation refuses to run while readers exist.

After a [segment write, truncation or sync error](VERIFICATION.md#segment-io-errors), the open store rejects further admissions, including manifests that reuse all chunks and inline action updates. A failed append charges its full reservation until reopen. Verified reads of the preceding indexed prefix can continue. On reopen, a standard store charges any surviving unpublished suffix until audited trim. A [large store](LARGE_OBJECTS.md#recover-a-stopped-owner) authenticates the committed prefix before truncating a suffix during exclusive open. If eviction committed before truncation failed, the victim is already absent.

An [index commit error](VERIFICATION.md#index-sync-failures) makes the published revision uncertain. The store rejects new index transactions until reopened. Cached metadata from the old revision could otherwise authorize truncation of newly published bytes. Existing pinned inventory pages describe their original revision. The Rust server exits with an error on the first uncertain commit so a supervisor can restart it. Active RPCs may disconnect. Reopen before inspecting the current state or retrying maintenance.

Opening the segment alone cannot detect lost data. Keep the authoritative index and segment together.

Run `cargo test --locked` in `native/` for the segment and HTTP fixture. Follow the [Rust service checks](VERIFICATION.md#rust-reapi-service) for redb and gRPC. These tests do not establish power-loss safety.

## Mixed upload commits

A [mixed upload group](MIXED_UPLOADS.md) borrows two to four waiting
payloads from the queue on a standard owner. Only a read-only decline
permits ordinary redispatch. Once a write is attempted, the group
finishes together before any acknowledgement.

## Owner observation

The inventory captures admission charges and limits at the same revision. Treat sampled file lengths separately from quota and device allocation. The [health command](HEALTH.md) uses committed placement and pinned owner identities independently of the router. It leaves routing and repair state unchanged.

## Historical placement

[Reclamation](RECLAIM.md) requires exclusive access to the committed directory set and exact generation. Verify all three current copies before retiring a previous assignment. Use one audited ownership map per page with victims. Update it only after each durable transaction and leave segment trimming separate.

## Verified frontend reads

A [single-upstream frontend](FRONTEND_RAM.md) can retain immutable full reads after size, SHA-256 and stream completion checks. Resident bytes and keys have separate ceilings. Four transfer permits bound concurrent fills and evicted payloads still pinned by readers. Visiting only occupied slots avoids walking thousands of empty entries under a small byte budget.

A [router](ROUTER_RAM.md) shares one optional clock across all owner groups and routing snapshots in the process. The key is the digest and declared length in the one supported instance. Batch reads and complete ByteStream reads publish only verified objects. Range hits can use those bytes. Range misses stay on the existing proof path. A batch copies each admitted payload out of its RPC buffer so a small resident cannot pin an entire response. Each distinct key counts once per batch for admission. Ingress limits still cover the whole response, including repeated positions.

The cache lives at the two public read handlers, after request validation, placement selection and any required quorum receipt checks. Internal reads, presence checks, dependency validation, repair and migration continue to use authoritative storage. A hit can outlive removal on storage. Operators must keep retention of verified bytes disabled when access must end at eviction.

## Live reconciliation

[Reconciliation](RECONCILE.md) merges bounded, ordered inventory pages across the current triple. The exclusive cursor cannot cross an unseen key in a stable inventory. A changing group requires repeated passes. Historical rows never trigger writes. Recovery uses the same verified read, missing-only write and reread path as explicit repair.

## Stalled storage owners

A deadline failure creates a ten-second hint for a single pinned member. In two-ack mode a transient [mirror connection failure](GUEST_OUTAGE.md#paired-slow-connection-replay) reported as `Unavailable` after at least one second creates the same hint. On a standard two-ack cluster the [restart policy](decisions/0009-rolling-restarts.md) consumes the one permitted omission before dispatch. A large two-ack authority attempts each pin again and needs a fresh locally observed disconnect before omitting it. Strict publication and background repair still contact every required member.

## Process termination

Owners, frontends and routers register SIGTERM before store initialization or connection bootstrap. They check for pending shutdown before announcing service. Tonic sends GOAWAY and waits up to 30 seconds for existing RPCs. A drain timeout returns an error. Commit failure handling stays active during drain. Tokio signal support adds the locked signal-hook-registry dependency and avoids application signal handlers in unsafe code.

On Linux, [`local-cluster`](LOCAL_CLUSTER.md) supervises one router and
the original three owners under a leased root. The default three-ack
mode stops the group on an unexpected managed exit. After readiness in
opt-in two-ack mode, the same router and two surviving owners can serve
while one managed owner is offline. Degraded CAS acknowledgements
require durable repair debt.

The launcher retains descriptors for the original owner directory,
segment and index, and records its committed member ID. A replacement
rechecks those file identities. It verifies the open segment descriptor
before locking it and opens the pinned index through `/proc/self/fd`.
Strict startup checks the member ID before serving on the original
address. A failed attempt defers another check for 60 seconds, with at
most one replacement start per owner in that window.

The launcher monitors the root name against the leased inode, including
while a replacement waits for readiness. Root identity loss cancels the
replacement and stops the group. Router loss, startup failure and two
simultaneously offline managed owners also stop it. SIGINT or SIGTERM
can cancel startup or replacement. Cleanup retains and reaps a child
that has yet to announce readiness. Appended owners remain externally
managed. Cold reopen requires all committed owner identities to
respond, including in two-ack mode.

## Scan-resistant RAM admission

An optional [second-hit policy](RAM_ADMISSION.md) remembers up to 4,096 digest and size pairs after fully verified misses. It retains a payload only on a second verified fill while the marker survives. The default policy still admits the first verified reply when caching is enabled.

## Live operator views

An [exact digest lookup](CLUSTER_DASHBOARD.md) takes one active placement
snapshot. The router maps the digest to a triple and requests one page
from each pinned member in parallel. The exclusive cursor is the immediate
bytewise predecessor or the start of the key space. This makes the first
merged key sufficient. A larger neighbor establishes that the requested
row is missing on the responding owners. Unanswered slots stay unknown.
The lookup shares the dashboard's admission limits and returns no neighbor
data or payload bytes.

[Cluster capacity](CAPACITY.md#committed-local-cluster) reads the same
owner accounting as local inventory. The CLI pins the committed placement
under a shared lock. The dashboard uses one active router snapshot. Both
send one bounded metadata request per owner in parallel. A probe holds the
owner's observation slot while it samples file sizes and free space,
releasing the store lock before filesystem calls. The group minimum covers
the three remaining quotas only when all three owners report usable
segments. A two-ack write policy does not relax this reporting rule.

[Repair status](REPAIR_STATUS.md) uses a local Unix socket and a bounded snapshot of the active authority. [Growth estimates](ESTIMATE.md) reuse the ordered three-owner inventory merge and placement history. File allocation and available filesystem bytes are sampled separately from revision-bound logical quota. An optional [owner reserve](SPACE.md) checks space before new writes.

## Replica inspection and offline batching

[Scrub](SCRUB.md) shares the bounded union walk with reconciliation. Its separate cursor prevents a read-only pass from advancing a repair job. It requires a reachable inventory on every member and verifies payloads without publishing repairs. A busy owner's inventory can retry at the original cursor under the existing five-second deadline. Reconciliation still attempts each inventory once. [Batch reclamation](RECLAIM_BATCH.md) holds the offline locks across at most 16 pages and 64 victims. It reuses one audited reference map, commits each removal separately and drops locks before writing the report. A lost report requires retry from the original input cursor.

[Mirror](MIRROR_METRICS.md) and [frontend](RAM_METRICS.md) counters share one loopback HTTP implementation with four connections per listener, fixed series and a 16 KiB response ceiling. A router must leave all configured member ports available during restarts.

## Read concurrency

[Public read admission](decisions/0047-public-read-admission.md) on
standard one-copy routers, fixed edges and live edges queues up to eight ByteStream reads and thirteen batch reads before
decoding for at most 50 ms. Three batch slots and five other unary
slots share an eight-response ceiling. Other unary calls can take
idle batch slots. Streaming writes retain separate transfer admission.
Large edges keep immediate admission because they also reserve scratch space.

The optional [frontend coalescer](RAM_COALESCING.md) shares one verified full read across eligible callers and retains a transfer permit per reader. [Router fallback](READ_FALLBACK.md) bounds the first-frame wait without simultaneous peer reads. [Parallel scrub](SCRUB_LOAD.md) works one digest at a time and falls back to serial verification when three buffers exceed 16 MiB.

## Repair progress and revision lifetime

[Recovery](REPAIR_FAIRNESS.md) defers a transiently unavailable group within a page and rotates the first row on each sweep. The original scan boundary stays fixed when a stalled page runs work out of order. [Inventory pins](CAPACITY.md) expire at a fixed deadline even without a continuation. [Growth and replacement](MAINTENANCE_FENCES.md) release placement and store locks before writing reports.

## Native verification boundary

The [cache migration rehearsal](CACHE_MIGRATION.md) operates as a Bazel
client. Every phase has its own output base. Only the destination seed
permits uploads. A successful build still has to match the recorded
actions and the selected files. The runner changes no service membership
or client settings. A partial destination can outlive a failed trial.

The [offline explain command](CACHE_DIAGNOSIS.md#compare-two-builds-offline)
reads two bounded local Bazel execution logs. It compares recorded spawn
inputs and attributes observed outcomes without opening a Forge store or
contacting a cache endpoint.

The [Bazel expansion probe](BAZEL_GROWTH.md) keeps one gRPC connection
across a live append. The probe cannot reconnect. Direct reads pin the
expected storage identity and bypass router caches. Bazel runs separately
with a fresh output base for each build. These checks distinguish connection
continuity, cache reuse and actual replica recovery.

Keep developer drivers under Cargo examples and cross-process checks in integration tests. Neither becomes a service dependency. The [wire fixture](WIRE_CONTRACT.md) constructs gRPC messages independently of the generated clients. The [Bazel runner](../native/service/examples/bazel-evidence/README.md) checks real execution logs and output bytes. [Process fixtures](RUST_PROCESS_HARNESS.md) exercise actual owner and router lifecycles. The [Cargo layout audit](CARGO_LAYOUT.md) records why the service excludes the reference storage feature. The [dependency guard](../native/service/examples/dependency-check/README.md) checks that boundary in CI.
