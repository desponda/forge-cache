# Production requirements

The [team service rehearsal](VERIFICATION.md#shared-endpoint-and-storage-recovery)
covers process failures on one Linux host. Require the same address to work
through a router host failure, measure actual interrupted RPCs under load,
and lose an independent storage host during both active and prepared
placements. Check every assigned copy without router RAM before declaring
recovery. Include the full service manager lifecycle, full catalog, backup
restore and upgrade under traffic.

Exercise both immediate and [deferred output downloads](VERIFICATION.md#deferred-bazel-downloads).
Record misses at lookup separately from missing bytes after a hit.
An accepted result must remain readable across the claimed failure.
Repeat with new connections, cold router RAM and a real outage during
transfer. Record any client retry, local fallback and nonzero build exit.
A successful replay after restarting the build cannot clear a failed run.

The [offline copy](TEAM_RESTORE.md) and [upgrade rehearsal](TEAM_UPGRADE.md)
require planned service stops. Record lost writes relative to a restored
cut, time to first verified cache hit, outstanding repair work, and
time to restore all copies. Repeat with an interrupted copy, full
destination, power loss after publication, and a lost source volume.
Keep the external receipt and original data until all direct owner
checks pass. Qualify online backup and rollback separately.

The [team rebuild](QUORUM_REPLACE.md) keeps the same port and changes
one member identity. Qualify recovery after abrupt drive loss with
foreground reads and writes. Check every acknowledgement at the current
pins, including work admitted during the proof scan. Test the limit on
replacement history, a failed destination and a stale returning disk.
A successful worker exit alone cannot establish three-copy redundancy.

The [quorum lab](QUORUM.md) demonstrates metadata process replacement and
recovery on a single machine. A production claim requires independent
physical failure domains, concurrent foreground writes through loss and
rejoin, bounded log and database growth, catalog backup and restore, pressure
on the shared usage record, and agreement after a topology change. Include
network, log, database and stranded owner bytes in amplification results.
The [twelve-guest Bazel test](VERIFICATION.md#bazel-during-live-repair) holds
the node offline through one hit on one physical machine.

Before enabling [file-only action updates during an outage](LARGE_TEAM.md#opt-in-to-action-publication-with-one-owner-unavailable),
measure end-to-end build outcomes during a prolonged disconnect. Check
strict and opted-in endpoints separately, including recovery, ambiguous
replies, a full repair queue, turnover in the client connection pool and
loss of a second owner. Count both full proof reads and any subsequent
downloads in the traffic budget.

The [batch pressure trial](VERIFICATION.md#concurrent-batch-publication)
isolates concurrent CAS clients. Repeat on durable media with traffic
from real builds, including ByteStream writes, cancellation, a slow voter,
different router counts and queues at their limits. Report declined
items and ambiguous outcomes alongside latency for successful requests.
Check [disk-backed write admission](BATCH_ADMISSION.md) for head-of-line
blocking, mixed request sizes and queued cancellations. Confirm that
claimed groups retain their writer charges after disconnect and that
repair catches up while foreground writes continue. Preserve raw
RPC outcomes and the actual number of items committed during overload.
The [loopback endpoint drills](QUORUM_DRILL.md) check a switch between
requests and an interrupted read. Require an explicit failed first RPC,
a verified whole read through the standby and a successful cold audit.
Repeat against the deployment's actual load balancer with concurrent
clients. Monitor [owner health](QUORUM_HEALTH.md), reachability of the
catalog majority, client latency and failed requests independently.

The [online catalog expansion](QUORUM_GROWTH.md) drill covers interrupted
copying and cold restart in ten guests. Still require independent disks and
hosts, p99 latency and refusals through cutover, concurrent client retries,
capacity pressure on a destination and a safe policy to reclaim retained
copies. The [two-copy outage trial](../test/guest/quorum-growth/vm/OUTAGE.md)
exercised concurrent loss of a voter and an owner after activation. Before
rollout, repeat on independent hosts under sustained traffic. Vary the
number of routers and measure repeated source reads, attempted repairs,
confirmed retirements, metadata contention and time to restore all copies.
Verify bounded refusal at full backlog and no stale retirement when a
ticket is renewed. Measure client-visible interruptions during router
replacement. The short drill pauses traffic while both routers are down.

The [128 MiB dedicated owner](LARGE_OBJECTS.md) isolates scratch space,
append recovery and verified range reads on one filesystem. The
[large-object cluster](LARGE_CLUSTER.md) uses one local action authority
and profile-bound owner pins. Three acknowledgements are the default.
The [opt-in two-ack append procedure](LARGE_REPAIR.md#append-a-triple-while-serving)
requires healthy pinned owners and an empty durable repair ledger to start
the bridge. Debt admission stays fenced during the transition. A moving
write requires all three destination acknowledgements before all three
current acknowledgements. Steady two-ack operation can resume on the
committed generation after publication.

Run the [large two-ack Linux drills](VERIFICATION.md#large-two-ack-recovery-and-live-append)
before qualifying that profile. Require exact owner bytes, recovery with
the ordered committed membership and attribution of every repair
obligation to its generation. Demonstrate that an abort preserves the
old layout and acknowledged writes, that retries work with verified
staged copies, and that a stale writer or repair cannot mutate the new
ledger. Test interrupted publication and a strict reopen on the
original volumes. The loopback drills exercise one authority and one
physical failure domain.

Budget the shared two-file, 256 MiB authority scratch allowance across
foreground reads, uploads and background work. Budget owner staging,
durable copies and index growth separately. Qualify concurrent transfers
against a hard memory budget and nearly full devices. Interrupt each
replica during admission and verify acknowledgements and retries after
cold reopen. Measure p99 and refusals during append, abort, rejoin and
restart. Keep repair obligations, payload transfers, scratch, page cache
and device I/O as separate observations. [Large repair measurement protocol](LARGE_REPAIR_COST.md)
Independent host and disk loss, power-loss recovery, sustained mixed load
and authority-loss qualification remain open.

Keep `FORGE_LARGE_REPAIR_VERIFY` off by default. The [single-miss
trials](LARGE_REPAIR_COST.md#measured-transfer) measured router–owner bytes.
Require sustained repair with independent persistent devices and a mixed
router rollout. Track device traffic, CPU, RSS, backlog age and foreground
tail latency. Preserve every ticket on failed owner verification.

The [large team profile](LARGE_TEAM.md) adds a shared voter
quorum and two routers. Budget 256 MiB of scratch per worker, 512 MiB for a
pair, plus owner staging and durable storage. Single-host tests exercise
router reopen, interrupted replay and repair to the original volume.
Qualify real builds under concurrent transfers and repair on independent
hosts, and account for retries, refusals and pressure on the voter stores.
For [online expansion](QUORUM_GROWTH.md#large-quorum-append), budget a
separate 128 MiB of scratch for the copy worker. Test cold restart, a
failed destination, retry and capacity refusal under foreground load.
[Replacing a permanently lost volume](QUORUM_REPLACE.md#replace-a-large-owner)
requires two healthy survivors in that group, the original catalog and
a fresh empty owner. Rehearse interruption after selection, stale disk
rejection and recovery of a previously added group on the intended storage
class before relying on the procedure.

[Guest kernels on one machine](GUEST_DISKS.md) exercise separate page caches, block queues and network timeouts. They share a physical failure domain. Require independent hosts, durable metadata quorum, physical storage counters and sustained churn before drawing deployment conclusions.

Forge Cache is a Linux content-addressed storage service for build infrastructure. Its target is sustained operation with at least one decimal petabyte of unique live payload across independent failure domains. This document defines release gates. The current implementation is **pre-production, single-host and restricted to trusted local use**.

The [static cluster experiment](decisions/0007-sharded-mirrors.md) checks process loss on one host. The identity check detects accidental volume swaps on the same build. The [action database receipt](MEMBERSHIP_RECOVERY.md#action-database-receipt) rejects an older membership file when the current action index survives. It cannot distinguish a byte-for-byte clone, authenticate peers or fence a coordinated rollback of both files. Three local acknowledgements still share a failure domain. The [growth experiment](decisions/0008-weighted-growth.md) measures reassignment and checks offline transfer within one host. A prefill rate limits logical input per process. Measure aggregate disk and network costs, foreground p99 and shutdown duration on real volumes. The [restart trial](VERIFICATION.md#rolling-owner-restarts) exercises a single failed owner per triple on loopback. Qualify prolonged outages, queue exhaustion, network partitions and router loss separately. The production replication, scale and recovery gates below remain open.

For [volume recovery](VOLUME_RECOVERY.md), verify the external mount identity and recheck the store on every start. Require an independently recorded acknowledgement ledger, tests for partial writes and uncertain index commits, fencing of the prior writer, and a recovery trial on the intended storage class. The local ext4 drill covers capacity exhaustion across clean reboots. Power loss and attachment on a different host remain open.

## Disposable data

For [one-copy CAS turnover](DISPOSABLE_CACHE.md#reuse-a-fixed-amount-of-cas-space),
measure device reads, writes, flushes and busy time per successful build
while rotating the full working set. Count failed admissions and local
rebuild time. Interrupt writes after retirement, after the gap write,
during append and at index commit. Verify retained bytes, cold restart
and safe misses. The [rolling pressure fixture](VERIFICATION.md#rolling-one-copy-cas-turnover)
checks retained historical homes, typed refusal, exact capacity reporting,
and two process losses with the enrolled edges still running. Sustained
turnover on independent devices and the hit-to-download race remain open.

Qualify [action-shard pressure](VERIFICATION.md#action-turnover-under-pressure)
at a fixed disk budget. Count successful builds, recomputation, refused
writes, metadata syncs and CAS occupancy through several complete
rotations. Measure startup time and memory at both caps. A full CAS
volume can still reject writes after action metadata is retired. Repeat
with real projects and independent hosts before recommending defaults.

The [one-copy profile](DISPOSABLE_CACHE.md) is limited to trusted local
experiments. They have no repair.
The local router owns one action index. [Replacing a lost volume](DISPOSABLE_CACHE.md#replace-a-lost-owner)
requires stopping that router, fencing the former owner and verifying a
fresh mount. Keep the index on stable storage. Rehearse interruption at
each commit boundary, rollback of either file, candidate reuse and lost
client reads. Keep other writers out until the new pin is committed.

The [multi-edge layout](DISPOSABLE_CACHE.md#independent-action-shards)
has one authority per action shard. [Ordinary live roots](DISPOSABLE_GROWTH.md)
allow one CAS append. Rolling roots support repeated additions. Each group of edges needs one local lock domain.
A [fixed fleet](DISPOSABLE_FLEET.md) coordinates groups using trusted
operator transfers. This assumes all serving edges participate, control
state survives and no root is cloned or rolled back. An absent member
can block activation or confirmation indefinitely. Test process loss,
delayed reports, full disks and recovery on independent hosts. Measure
alternate reads, duplicate uploads and client latency during mixed
placement. Prove safe replacement of a permanently lost root before
relying on this path for unattended operation.
The layout cannot use the local router's replacement procedure.
[Successive additions](OWNER_ROTATION.md#add-capacity) need tests with
a lagging old binary, repeated crashes on both sides of the v2 rename
and a missing historical owner under load. Require bounded probe counts,
one deadline per lookup, exact earlier files and explicit recovery of
a stalled adoption. Measure tail latency and CAS traffic per build.

The [rolling trial](TRY_ROLLING.md#measure-outage-and-refill) samples a
healthy action while a client rebuilds. Repeat with simultaneous clients,
uneven shard load and near-full disks. Count failed builds, upload
warnings and retries alongside device activity. Repeat on independent
machines with a lost action store before drawing availability conclusions.

With [rolling roots](OWNER_ROTATION.md), the operator can retire a
permanently fenced CAS slot while other slots serve. The operator must
keep every control root and all action stores. Rehearse loss of a
candidate between preparation and activation and require a clean refusal
on every fenced route. Verify no stale hit during dependency checks.
Repeat with typed large owners, small sidecars and outputs above 16 MiB.
Measure transfer and spool pressure while a replacement is prepared.
Test stalled uploads before and after admission and also after a hit.
Independent host and storage failures, root replacement and continuous
operation through an interrupted download remain open. Verify both action and payload loss, including
hot-key skew, saturation and restart with no new writes. Keep the shared
service gates separate. Before using replaceable disks
at scale, measure how many local recomputations, upload warnings, failed
downloads and retries each removal causes. Include disk-full responses,
cold restart, loss immediately after a hit and complete erasure of one
owner under concurrent traffic. Demand correct surviving hits and zero
false write acknowledgements. Evaluate the cost per successful build
including lost compute, traffic, service time and storage.

Qualify the [optional five-second handoff](VERIFICATION.md#download-after-a-hit)
separately. Count extra lookup misses from its size and memory limits,
downloads delayed beyond the window and downloads sent to another router.
Measure peak RSS with stalled responses. Disable it where owner access
changes must take effect immediately.

For [large disposable files](DISPOSABLE_LARGE.md), measure writes and
busy time on edge scratch and owner disks separately. Exercise full
scratch, slow receivers, cancellation and simultaneous 128 MiB transfers.
Verify that held files stay charged through outstanding I/O. Include
short range reads and large action hits in read amplification measurements.
Large layouts require fresh stores. Exercise a live append on ordinary
roots and repeated additions on rolling roots. Include a staged upload,
mixed fleet phases, cold restart and an unavailable owner. Verify the
aggregate spool limit during fallback.
There is no in-place conversion between storage profiles.

## Data contract

Enable [directory publication](DIRECTORY_OUTPUTS.md) only after upgrading
every action reader, writer and maintenance tool. Keep a consistent backup
of the old deployment for rollback. Turning the setting off preserves the
new records and the store format marker. Require a cold restart with no
uploads, exact materialized files, mode checks, a missing child and a
damaged replica drill. Verify both descriptors and descendants across
placement changes. A single-host replay leaves independent-host recovery
and tail latency under load open.

Measure [successful refills](REFILL_COST.md), [capacity refusals](REFUSAL_COST.md) and [mixed churn](RETENTION_COST.md) separately. Require identical admission outcomes and exact surviving data after reopen. A committed eviction can survive an interrupted refill.

For a [resumed growth pass](GROWTH_RESUME.md), verify saved cursor use and foreground progress during actual copy windows. Audit every destination before publication. Measure the full interruption through the first verified routed read. Test fresh writes to moving and stationary buckets.

During [mixed restart trials](READWIDTH_RESTART.md), require verified read and write progress during startup, reconcile durable copies after drain and report refusals alongside latency. Keep parallel mode opt-in pending persistent-volume and multi-host evidence.

With [owner-local checks](decisions/0011-owner-verification.md#automatic-repair), enable owners before the authority and reverse the order for rollback. Monitor pending age during the transition. A missing verifier can delay completion even after a successful write. Compare owner CPU, device reads and foreground latency alongside [repair traffic](REPAIR_COST.md).

Exercise [foreground repair](REJOIN_PRESSURE.md) with two and three occupied router slots. Record transfer deferrals, oldest pending age, write p99, verified throughput, outstanding bytes and physical device writes while owners rejoin. A finite run draining after traffic stops cannot establish a sustained recovery rate.

For [repair completion](decisions/0013-repair-completion.md), test interrupted commits, queue saturation, stalled members and actual disk writes. Count completed obligations only after the index commit. Measure delay to recover usable backlog capacity under sustained churn. For a connected stall, record active repair jobs, per-group debt age, foreground p99, refusals and process memory while continuously admitting new obligations. Check that a second repair leaves a foreground slot free at admission.

[Edge repair](decisions/0012-edge-repair.md) demonstrates local crash recovery. Two local owner acknowledgements plus a durable local obligation cannot meet the three-host release contract. Require recovery from loss of the metadata host and measured repair throughput under contention.

Treat [owner verification](decisions/0011-owner-verification.md) as a trusted loopback optimization. Require authenticated, fenced membership and independent failure domains for remote deployment. Account for hashing and read load at each owner and measure cancellation, backpressure and outage recovery under sustained traffic.

Require [router range verification](ROUTER_MEMORY.md) to cover terminal errors, short final blocks and cancellation after the last data frame. An incomplete attempt must leave no proof or downstream output.

Bound verification scratch and retained output independently. [Cold verification](COLD_RSS.md) must reject corrupt chunks outside a returned slice. An offline payload check must revalidate data after a warm proof.

[Online expansion](LIVE_GROWTH.md) is a production requirement. Measure foreground availability, p99, disk and network load during the copy, publication and restart. Check new keys that sort behind the inventory cursor, every acknowledged moving key on all assigned replicas, interrupted publication and attempts to serve a stale layout. [Live edges](decisions/0016-live-edges.md) can continue reading across local placement changes. Qualify degraded writes and many simultaneous frontend transitions under sustained load across independent failure domains. The local tests leave these gates open.

Require [paired expansion runs](GROWTH_TRIALS.md) with and without sustained write contention. Preserve failed attempts and inspect the old placement before retry. Report foreground refusals, tail latencies, transfers and physical writes alongside publication time. Recheck source inventory under simultaneous reader drain, member loss and a full queue. The guest file growth witness only orders the start of traffic relative to the first destination bytes.

Offline expansion must reject a missing, wrong-size or corrupt moved dependency on any destination before publishing membership. Reuse a verification result only under continuous exclusive ownership of the unchanged stores. Test references beyond the bounded memo and measure [cutover work](GROWTH_ACTIONS.md) separately from end-to-end interruption.

A wrong storage member response fails the mirrored operation even in two-ack mode. Before enabling [parallel calls](REPLICA_BOUNDS.md) by default, demonstrate bounded transport memory through cancellation and owner retirement, durable repair convergence after interruption, and stable tail latency with concurrent clients across groups.

1. Verify the digest and byte count before publishing a blob. A successful read must return the requested content. Verify ranges against trusted chunk metadata. Corruption, missing replicas and stale locations must never produce a successful wrong response.
2. Separate immutable chunks, ordered manifests and mutable action results. Publish an action only after its output closure is available. Pin that closure during a read. Missing or unverifiable outputs produce a safe miss. Cache eviction can remove unleased data. Forge is not the sole copy of durable user data.
3. Define the write acknowledgement point for every durability mode. For the first replicated profile, commit payloads on three distinct hosts before acknowledging the manifest through a metadata quorum. Retain read availability after one host failure for acknowledged, unexpired data. If placement cannot be satisfied, reject new writes with a retryable error. Never silently reduce durability.
4. No refresh writes on a hit. Bound volatile popularity state. Schedule scrub, repair, garbage collection and relocation separately with per-device bandwidth limits. Report traffic for each cause. Repair must verify a healthy source and preserve the last known good copy.
5. Enforce limits on memory, concurrent streams, queue depth, temporary bytes, metadata growth and physical space. Reject excess work early. Expose backpressure. Prove that small or empty objects cannot exhaust metadata under a payload-only quota.

## Striped receipt limits

Keep [striped receipt accounting](decisions/0036-striped-receipts.md)
opt-in. Qualify the added metadata reads, hot-lane contention, wide
batches, lost acknowledgements, skewed borrowing, repair backlog,
rebuild, withdrawal and cold recovery on independent hosts. Require
confirmed work and complete readback at the target load. A fast refusal
does not improve successful throughput.

## Horizontal architecture to validate

For multi-group reads, require verified bytes in original request order. Measure latency, refusals and retained response memory with unique and repeated digests alongside concurrent writers. Include a slow group and cancellation during replica fallback.

For [multi-group presence](GROUP_LOAD.md), compare verified throughput at fixed p99 and refusal limits. Include retained request bodies after cancellation, process memory and simultaneous writes. The local paired test does not establish node scaling.

[Local edges](EDGE.md) exercise multiple processes on one host. Require independent failure domains, authenticated routing and metadata quorum before relying on this topology for host loss. Measure latency and refusals alongside aggregate throughput.

- **Request path.** Stateless REAPI front ends route by trust domain and digest to versioned virtual shards. Avoid a central service on each hit. Separate admission for reads, writes and maintenance. Use bounded streaming and cancellation throughout.
- **Placement.** Spread shard replicas across hosts and configured rack or zone boundaries. Start with one deduplication domain per trust boundary. Evaluate co-locating manifests and chunks against network fan-out and lost deduplication. Track skew from hot keys and unequal drives.
- **Metadata.** Use an established replicated consensus implementation per shard group for ownership epochs, manifest publication, leases and tombstones. Reject stale owners. Avoid cross-shard reference counting without a recovery protocol. Stage chunks before publication. Fence reclamation against concurrent publishers and readers. Prove safe orphan cleanup after interrupted commits.
- **Expansion.** Copy, verify, switch ownership, drain readers, then reclaim. Kill the coordinator at each transition. Ensure idempotent recovery, no cluster-wide stop and bounded foreground impact. Adding a node must not require rehashing all stored objects.
- **Inventory.** Index every committed object. Serve cursor-based pages bound to a snapshot with expiry. A cluster-wide exact snapshot requires a consistent cut across shards, including in-flight migrations. Show unavailable shards and stale revisions. Never present an incomplete total as exact. Keep inventory queries off the request path.
- **Operations.** Require authenticated transport, scoped read/write permissions, isolation of untrusted build writers, restrictive defaults, audit logs, dependency provenance, rolling upgrades and rollback drills before shared access. Test denial cases and redaction. Keep credentials and raw build artifacts out of reports.

## Evidence required before release

| Gate | Required evidence |
| --- | --- |
| Integrity | Independent model and fault tests for truncation, bit flips, stale replicas, crash boundaries and concurrent eviction. Zero wrong successful reads and zero lost acknowledged leased blobs within the declared fault model. |
| NVMe efficiency | Compared with a pinned external cache baseline on the same trace and hardware. Report host bytes written per new payload byte, CPU per GiB, resident memory, physical occupancy, hit rate and p50/p95/p99 by object size. Zero read-triggered payload refresh bytes. |
| Scale out | Test 3, 6 and 12 equivalent nodes with a load generator that has measured spare capacity. At fixed latency and error budgets target at least 80% of linear throughput growth from 3 nodes. Publish per-shard skew and the first saturation point. |
| Recovery | Inject host loss, network partition, slow disk, full volume and interrupted rebalance. Measure detection, degraded throughput, time to restore redundancy and bytes moved. Verify previously acknowledged objects independently. |
| Sustained load | Run a 72-hour trace under churn, including upgrade and rollback, while sampling queue depth, memory, device writes, errors and latency. Set numerical workload-specific latency, error and recovery budgets before testing. Publish any breaches. |
| Petabyte claim | Exercise at least 1 PB of distinct stored payload, excluding replicas, under a real mixed workload. Verify inventory, node replacement, online expansion and recovery. Label smaller runs and simulations by actual scale. |
| Distribution | Owner-approved license, third-party notices, supported protocol matrix, compatibility fixtures, migration procedure, operator runbook and vulnerability reporting process. |

The owner must review these gates before issuing a production release. Existing tag CI packages source after tests and does not enforce licensing or certify production readiness. Do not create release tags autonomously. Record each tested revision, deployment profile, hardware, traces and limitations. A gate without evidence remains open.

The [guest scale sweep](GUEST_SCALE.md) and [persistent live append](GUEST_EXPANSION.md) supply single-host controls for verified bytes, replica placement, latency and guest block traffic. The clean scale repeat reached 27.7% of linear throughput at 12 owners with two client lanes and a 64 MiB corpus. Before using a new run for the scale gate, demonstrate measured client headroom with the same corpus and agreed p99 and error budgets, report bridge drops and per-shard skew, and collect independent device and network counters. Separate fresh seeds, steady verified hits and mixed activity when accounting for storage writes.

The [four-guest traffic drill](K3S_REOPEN.md#foreground-traffic-and-repair) uses one host and a planned router gap. Keep the foreground client running through router replacement on independent machines before claiming continuous availability. Match every acknowledgement to a readback on the repaired owners and report both refusal counts and unacknowledged attempts.

## Capacity planning

Run the portable Rust calculator for 1 PB of unique encoded payload, three copies, 32 TB per node and 75% target occupancy.

```sh
cargo run --locked --manifest-path native/Cargo.toml --no-default-features \
  --example capacity -- 1 3 32 75
```

At a 128 KiB mean chunk size this yields 7,629,394,532 chunks. Assuming a 64-byte index entry, the index alone consumes about 488 GB per copy. The resulting 126 hosts are a lower bound for this example. Actual chunk distribution, manifest references, journal space, replication skew, failure reserves, network and IOPS constraints require separate sizing. The calculator models capacity using these assumptions.

For a payload-only comparison at fixed unique bytes, use the copy budget
calculator.
[Reproduce the one- and three-copy trial](REPLICA_COST.md) to measure
owner-device writes, flushes and busy time separately.

```sh
cargo run --offline --locked --manifest-path native/Cargo.toml --no-default-features \
  --example copy-budget -- 1000000000000000
```

Append a saved [quorum capacity report](QUORUM_CAPACITY.md) from an active
placement to include measured indexed chunk bytes and payload and index
file allocation. Append `--json` for exact decimal strings. The report shows
write acknowledgements separately from the three-copy placement target.
An unavailable owner or an explicit `null` value makes the associated total
unknown. A missing metric key is malformed. Keep an owner's indexed chunk
bytes separate from allocation.
The model excludes indexes and other overhead, and the observations may
include retained copies. They exclude voter storage and device writes.
The input unique byte count is supplied separately. Use a complete receipt
inventory from the same quiet deployment when comparing it with owner
observations.

## Decisions to compare with current primary sources

- Compare SIEVE with a simple baseline on build traces. [The NSDI paper](https://www.usenix.org/conference/nsdi24/presentation/zhang-yazhuo) studies web caches. Shared chunk ownership changes the cost of eviction here.
- Evaluate placement and recovery throttling against [Ceph placement groups](https://docs.ceph.com/en/latest/rados/operations/placement-groups/) and [CRUSH failure domains](https://docs.ceph.com/en/latest/rados/operations/crush-map/).
- Track [upstream REAPI](https://github.com/bazelbuild/remote-apis) against the pinned schema in this tree. Verify capability negotiation and interoperability before enabling protocol extensions.
- For every storage or protocol decision, cite the source version, record alternatives and publish the workload that could disprove the choice. Recheck current upstream changes before implementation.

## Operational evidence

[Helm checks](OPERATIONS.md) cover rendered configuration only. Verify filesystem durability, exclusive access, available space and restoration on the intended storage class before rollout. A successful [identity probe](HEALTH.md) cannot prove blob integrity, free capacity or action availability.

## Historical copies

Limit [reclamation](RECLAIM.md) to offline, small dedicated CAS stores with original member directories. Repeated pages require repeated full audits. Validate power interruption, persistent volume behavior and time to reopen before automating cleanup.

## Retained content

[Frontend](FRONTEND_RAM.md) and [router RAM](ROUTER_RAM.md) default off. Verified copies can outlive owner eviction or access changes. Restart every caching frontend and router to purge them. Preserve publication checks on every quorum hit. Test owner loss, cold misses and warm responses separately. A hit cannot establish the existence of a durable copy. Include in-flight reads, encoded buffers and allocator overhead when sizing memory. Validate sustained RSS and mixed workloads independently.

## Online inventory limits

Before adding load, check [per-owner capacity](CAPACITY.md#committed-local-cluster).
Treat partial reports and write fences as unknown group headroom. Monitor
physical free space separately. A shared disk can appear in several rows.
Exercise a stalled filesystem query, concurrent live growth and an owner
restart under sustained traffic. Verify that probes stay bounded and that
a full or silent owner cannot be mistaken for available storage.

The [cluster digest view](CLUSTER_DASHBOARD.md) is a point observation of
up to three indexes. During a move, keep its generation with the result.
Only answering members can provide negative evidence. Check content
integrity separately and measure the impact of concurrent inventory
traffic on build latency before opening the view to many operators.

A [live sweep](RECONCILE.md) observes independent owner revisions. Test concurrent member loss, foreground pressure and restart on persistent devices. Keep concurrency under operator control until shared maintenance admission is available.

## Stalled mirror limits

[Connected-owner coverage](VERIFICATION.md#stalled-owner) uses process suspension on loopback. The first timeout and in-flight requests may still miss client deadlines. [Slow connection trials](GUEST_OUTAGE.md#paired-slow-connection-replay) cover a single absent guest. Measure client tails across cooldown expiry, stale hints after early recovery and the resulting repair traffic. The [connected repair stall](STALL_COST.md) uses a timed relay and one preseeded page on the same physical host. Qualify sustained repair and foreground availability with controlled storage delay on persistent volumes. Use independent hosts for fault-domain evidence and include router or authority loss, a network partition, and owner rejoin. Reconcile acknowledged bytes and pending obligations after restart. Record per-device bytes and flush latency, per-process memory, queue pressure and false timeouts so recovery speed can be compared with resource cost.

## Graceful termination

The transport drain deadline excludes blocking storage work and runtime teardown. A signal during startup can wait for synchronous recovery. Preserve the directory pair and verify uncertain client outcomes following a forced stop. Validate the [Helm maintenance procedure](OPERATIONS.md) on a real volume and run the [container checks](IMAGE_SMOKE.md) before rollout.

## Mixed upload commits

For [mixed uploads](MIXED_UPLOADS.md), track device write completions,
flushes, busy time and latency by method through pressure and restart.
Check that failed groups do not produce success replies and a quiet
queue adds no intentional wait. Require independent device measurements
before inferring provisioned IOPS or cost.

## Workload validation

Run [real Bazel actions across membership changes](BAZEL_GROWTH.md).
Keep a client connection open through activation, check actual destination
reads and verify repaired output bytes on the returning owner. A sequence
of builds between transitions cannot establish the error budget during
the transition. Also measure foreground traffic while copies are in flight.
Use the [fixed-output replay](../native/service/examples/bazel-evidence/COST.md)
to separate wall time, remote reuse and disk writes by phase.

[Local load measurements](CLUSTER_LOAD.md) cover memory-backed storage on one host. Repeat the [reclamation comparison](RECLAIM_COST.md), [growth workload](PREFILL_IMPACT.md), [repair benchmark](REPAIR_LOAD.md) and [RAM comparison](RAM_LOAD.md) on dedicated devices before capacity planning.

## Space pressure and diagnostics

A preflight sample cannot reserve physical blocks. Verify [explicit owner refusal](CLUSTER_PRESSURE.md), index growth and the [repair queue](REPAIR_STATUS.md) on the intended volumes. Keep the router action directory provisioned independently. A sampled growth estimate omits later inserts and cannot authorize removal.

For [team space recovery](QUORUM_RECLAIM.md), record the maximum time a
source stays offline, the cost of verifying all assigned copies and the
source audit, foreground failures, repair lag and the time until the
next write fits. Test shared chunks and interior holes as well as a free
suffix. Require a strict reopen, exact bytes and unchanged receipts.
Measure segment length, reusable extents and allocated filesystem blocks
separately. Verify that fragmented space or a full catalog leads to
bounded refusal and never silent eviction.

For [shared receipt retirement](QUORUM_TURNOVER.md), exercise both
catalog limits and the largest permitted action payloads. Keep unrelated
uploads and verified hits running throughout. Record selection time, scan
work, aborts, missed deadlines, maintenance bytes and the number of
slots actually reusable per second. Repeat with voter compaction, a
failed writer, stale acknowledgements, a full repair queue and an owner
outage during sweep. Protect the dependencies of every surviving result.
A successful logical retirement alone gives no disk-space guarantee.
Keep automatic eviction disabled until the policy also protects clients
holding previously accepted results, including delayed downloads.

Repeat [protected withdrawal](VERIFICATION.md#delayed-downloads-during-retirement)
with queued responses, a client resuming a partial file, replacement of
the result and overlapping mark attempts during voter failover. Record
the delay from the client's observed hit to its last successful read.
The one-minute grace starts at the operator's confirmed mark check.
Slow response delivery consumes part or all of the available time.

## Maintenance acceptance

Verify [exclusive ownership](MAINTENANCE_FENCES.md) and replay the original reclamation cursor after a report failure. Measure lock occupancy, [index allocation through close and reopen](ALLOCATION_LOAD.md) and [volume headroom](SIZING.md) on representative storage. Short tmpfs runs cannot establish persistent volume cost or durability. Schedule independent scrub passes to detect payload damage that a membership probe cannot see.

## Direct chunk mapping rollout

Keep [chunk mapping](CHUNK_MAPPING.md) opt-in on dedicated direct volumes.
Apply the general release gates above and qualify the additional work done by
each mapping RPC.

- Saturate the four shared transfer slots and 16 waiters with a mix of
  registrations, mapping reads and ByteStream at the 16 MiB parent limit.
  Verify bounded memory, timeouts, cancellation recovery and progress for
  unary CAS and capability probes. Measure their tail latency while mapping
  verification and index commits hold the writer.
- Measure payload and allocated index growth, object and part charges, sync
  cost and device writes separately. Exercise both verified extent reuse and
  recipes that append new extents. Check inventory behavior and rehearse
  exclusive maintenance, backup and strict restore using the mapping format.
- Pin client versions and exercise the capability negotiation, default-off
  fallback and retry after response loss. Keep an acknowledgement ledger and
  verify both acknowledged parents and refused recipes after interruption.
  Qualify quota, corruption, partial writes and uncertain commits on the
  intended persistent volume.

The [recorded upload receipts](CHUNK_MAPPING.md#recorded-upload-receipts) and
[process and fault tests](VERIFICATION.md#direct-owner-chunk-mapping) supply
loopback evidence. Client compatibility beyond the synthetic driver and
deployment cost remain separate acceptance work.

## Read concurrency rollout

Keep shared fills, early fallback and parallel scrub disabled by default. Before enabling them together, measure foreground latency and owner calls with healthy and slow members, memory under cancellation, and persistent storage throughput. A local stalled process cannot model cross-host failures.

## Recovery under load

Verify [staggered restarts](STAGGER.md), [strict-mode recovery](REPAIR_RESUMPTION.md), [reclamation after SIGKILL](RECLAIM_RESUME.md) and [repair progress](REPAIR_FAIRNESS.md) before changing recovery behavior. Persistent-device latency, longer-term allocation and simultaneous independent host failures remain open.

## Live mirror replacement rollout

Qualify same-port replacement on the exact build in use. The supported
profile is one trusted Linux loopback authority with two required owner
acknowledgements, externally managed append-only standard owners with
pinned inventory and ordinary forwarding frontends. Keep the retired owner
offline and preserve the original and candidate volumes and the complete
action directory. Direct-routing edges, quorum, RAM, large or chunk-mapping
owners, retention and concurrent growth or offline maintenance are outside
this profile. [Operator runbook](REPLACE_LIVE.md)

- Keep an independent acknowledgement ledger for CAS and actions. Exercise
  healthy traffic, the two-survivor mask, loss of another survivor and the
  candidate copy and cutover. Verify exact payloads and action dependencies
  on the selected owners after strict reopen, including nested Tree files
  when directory outputs are enabled. Check that the retired volume receives
  no new writes and that successful degraded writes have matching debt.
- Interrupt before and after membership publication, lose a control reply,
  and retry the same attempt against the strict reopen. Require the exact
  predecessor or successor receipt, preservation of outstanding obligations,
  rejection of stale attempts and wrong pins, and repair retirement only
  after verifying the selected copies. Exercise abort and restore from the
  original volume and candidate refusal at quota.
- On representative persistent storage, measure foreground p99 and
  refusals during masking, copying, cutover and repair. Account for logical
  bytes copied, data and index allocation on both volumes, verification
  reads, repair backlog and device writes separately. Verify bounded memory,
  queue occupancy and recovery time while competing with foreground traffic.

The [Linux fixtures](VERIFICATION.md#live-same-port-mirror-replacement)
cover local process failures with one authority. A second unavailable owner
can block new writes, and clients must reconnect after authority restart.
Independent host or disk loss, network partitions, power-loss recovery and
sustained cost remain open release gates.

## Verification driver changes

Use the same workload, corpus, rejection cases and successful output checks when changing test clients. Record the driver for every timing result. Require a successful run with a real external build client alongside Rust wire tests. Keep existing CI gates until the [migration inventory](TOOLING.md) has matching positive and negative evidence.
