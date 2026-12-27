# Roadmap to the first release candidate

A team should be able to try Kiln on a laptop, see a second build reuse its
outputs, and understand exactly what happens when a disk disappears. The
same client configuration should keep working when the team adds capacity.
The first public target is a Linux Bazel remote cache. Execution scheduling
and new build-system integrations wait until the cache qualifies.

**Current decision** — pre-production. Use isolated test data on a trusted
host. The [production gates](PRODUCTION.md) govern promotion. Local loopback,
multiple guest kernels and independent hardware are three different levels
of evidence. A passing trial qualifies only the configuration it ran.

## Local and cluster

The product should have two starting points. **Local** gives one developer
a persistent cache and a way to inspect a build. **Cluster** should let a
team add storage without changing any Bazel flags or stopping the service.
An operator should be able to decide which outputs warrant replication
without choosing a different cluster based on file size.

The [rolling trial](TRY_ROLLING.md) exercises one-copy storage for
rebuildable outputs. The replicated kit retains three copies and repairs
a missing one. These are still separate layouts. File size, disk format,
replication and control state are fixed at provisioning. Changing formats
requires a [fresh destination](CACHE_MIGRATION.md).

The next cluster acceptance checks are shared across those choices.

1. [Add storage during service](OWNER_ROTATION.md#add-capacity). Two
   rolling frontends can append up to eight stores together. Above eight
   slots the [1,024-slot model](decisions/0053-wide-rolling-cas.md) keeps
   only two read homes per bucket. The [15-build trial](TRY_ROLLING.md)
   covers smaller widths. Measure hit loss, socket pressure and adoption
   time at higher fanout on separate hosts.
2. [Mix file sizes on a growing endpoint](VERIFICATION.md#replace-and-expand-a-large-rolling-fleet).
   Files through 128 MiB need a large layout from the start. Measure
   memory, spool bytes and verification time under concurrent load.
3. Fill disks, add empty ones and lose a storage machine during a build.
   Verify the surviving hits, count local executions and report every
   interrupted download. Repeat under skew on independent hosts.
4. Increase the number of storage and metadata shards independently.
   Measure requests, bytes, device busy time, queueing, tail latency and
   cost per successful build as capacity grows. Require measured limits
   and recovery times before making a petabyte-scale claim.

## Candidate and work in parallel

The replicated path uses the [shared catalog](QUORUM.md). Start with
two routers at one client address. Each has a RAM budget. Three etcd
processes share the catalog and three storage nodes hold the files.
Eligible writes can finish on two copies, with the third recorded for repair. Run the [first rehearsal](TEAM_ACCEPTANCE.md) on a
trusted Linux host. Expand to a second triple with the client running. Repeat on separate
hosts before making an availability claim. Prove the default three-copy
policy separately.

The [local authority](REPLACE_LIVE.md) is useful for trying the product.
Its replacement procedure cannot change shared membership. For a lost team volume,
[select a new identity and rebuild](QUORUM_REPLACE.md) using the original
catalog. The [worker recovery tests](VERIFICATION.md#recover-a-lost-team-volume)
stop reconstruction mid-copy and resume against the published placement.

| Delivery | Acceptance check | Current obstacle |
| --- | --- | --- |
| Install and understand a build | Start from a clean checkout, run the trial, attach a project, and explain cold, warm and edited actions from real logs. | The [installed Linux walkthrough](VERIFICATION.md#installed-service-and-cold-reboot) passed growth, repair and cold reboot on ARM64. Rehearse upgrade and rollback on the supported architecture matrix. |
| Keep one service available | Stop a router, then an owner. Reconnect at the same address, verify hits, publish an edit, observe repair, grow online and reopen cold. Report interrupted requests. | [Ten guests](../test/guest/quorum-growth/vm/POOL.md) covered a worker failure. [Twelve guests](../test/guest/quorum-growth/vm/dual/README.md) covered router guest loss, a client retry, online expansion, repair and cold reopen. Repeat under load and on separate machines. |
| Keep accepting builds | Fill the cache, recover space during traffic, and account for acknowledged data after restart. Compare whole builds under identical durability. | [Standard action retirement](QUORUM_ACTION_RETIRE.md) recovers metadata quota at the 64 MiB limit. Active two-ack shared-large catalogs have a separate [bounded action-pressure procedure](LARGE_ACTION_PRESSURE.md); neither path evicts payloads. Shared catalogs still stop at 65,536 receipts or 16,384 actions. [After growth](QUORUM_RECLAIM.md), a full owner reused an interior gap for a repair. [Manual receipt retirement](VERIFICATION.md#retirement-at-both-catalog-limits) recovered quota at the cap. [Protected large withdrawal](LARGE_RECEIPT_PRESSURE.md) also returns at most 16 receipt slots per minute. A separate [offline large sweep](LARGE_VOLUME_REUSE.md) demonstrated reuse at a fixed file length. [Pressure planning and refill tests](VERIFICATION.md#receipt-pressure-and-owner-reuse) now cover limited repeated turnover. The [striped catalog tests](VERIFICATION.md#striped-catalog-accounting) cover quota transfers and refunds. Continuous reclamation, the full action scan and the metadata limits remain open. |

## What determines the next candidate

1. **Finish a build through disk loss.** The [live guest stop](../test/guest/quorum-growth/vm/dual/large/README.md#hold-a-router-connection-across-live-owner-loss)
   preserved both deferred downloads on one connection after a hit.
   A [second run](VERIFICATION.md#rejoin-during-an-upload-and-repair-trial)
   kept two streams open and repaired a new upload after same-disk rejoin.
   [Fresh Bazel clients](VERIFICATION.md#bazel-during-live-repair) then
   fetched the exact output before the stop, during it and after repair.
   An [installed Bazel trial](VERIFICATION.md#publish-a-build-result-during-an-owner-outage)
   cached an edit with one owner offline, served a hit, repaired that owner
   and read the result back from it alone. The update used the shared large
   opt-in. The [five-volume trial](../test/guest/disposable-owner/README.md)
   withdrew an ext4 filesystem and published another result under the
   strict policy during a paced rebuild. Measure failed builds and network
   traffic under sustained pressure on independent hosts. Bound
   failure time with no spare, then [rebuild online](QUORUM_REPLACE.md#when-a-local-disk-disappears)
   with a repair bandwidth limit.
2. **Keep results usable through turnover.** The [manual withdrawal
   trial](VERIFICATION.md#delayed-downloads-during-retirement) covers a
   delayed download, cancellation and a restarted worker. Test slow
   response delivery and sustained automated turnover before promising
   clients a minimum interval after receipt of a hit. Preserve zero
   persistent recency updates on hits.
3. **Scale the catalog.** Fresh standard catalogs can [split receipt
   accounting across eight counters](decisions/0036-striped-receipts.md)
   in one metadata quorum. The existing capacity limits still apply.
   In [12 matched pairs](STRIPED_PRESSURE.md) each run verified 1,024
   writes through a second router. Mean write waves shortened by 2.6%
   with healthy owners and 9.3% with one stopped. Read waves slowed on
   average. The busiest counter used 148 of 8,192 initial slots. Keep
   striping opt-in. Exercise skew near capacity, interrupted repairs
   and withdrawals under sustained mixed traffic on separate hosts.
   Reconcile usage after reopen and measure metadata I/O separately.
4. **Make adoption reversible.** The [local canary](CACHE_MIGRATION.md)
   checks the previous endpoint, a destination seed, warm reads and
   rollback with fresh clients. Repeat with representative projects and
   an independently operated cache. Qualify interoperability with an
   existing execution service separately from cache-only reuse.

Use successful builds as the unit of comparison. Include an optimized
chunking baseline, measured recomputation, device operations, replica traffic and
recovery overhead in the [cost trial](decisions/0030-replaceable-data-volumes.md#compare-equal-service-levels).
Test clustered chunk sharing and alternate copy counts separately. A lower
acknowledgement threshold still targets three stored copies.

Each delivery has an implementation owner and a separate verifier. Bring
the command, failure cases, documentation and reproducible evidence through
review together. An open branch or a local experiment leaves the relevant
exit check open. Record the tested configuration, including any feature
that had to be disabled, when updating the table.

The [two-router burst trial](VERIFICATION.md#concurrent-batch-publication)
now checks accepted writes, cross-router reads and every affected object
directly on the repaired owner. Extend it to sustained traffic near the
receipt limit on persistent disks. Include the one-client cost as well
as overloaded traffic.

## Release checks

| Order | Outcome | Evidence required to close it | State |
| --- | --- | --- | --- |
| 1 | Replace a failed volume without stopping the router | Keep verified reads and writes moving during copy, reject incomplete action results, interrupt and resume or restore, drain the repair queue and reopen on the new volume. | [Local recovery](REPLACE_LIVE.md) passed the single-host replacement and strict-reopen checks. [Shared recovery](QUORUM_REPLACE.md) passed one installed volume loss. Independent hardware remains open. |
| 2 | See it work in one command | Start an isolated Linux trial. Verify Bazel hits and output bytes through owner loss, an edit, live replacement, expansion and strict reopen. Check the assigned copies directly. | [Run `./try-forge`](FIRST_BUILD.md#try-kiln). The [complete launcher passed](VERIFICATION.md#combined-bazel-recovery-trial) in an ARM64 Linux guest. The [Rust workspace](FIRST_BUILD.md#build-three-rust-tools) also checks 13 outputs with one owner offline throughout. |
| 3 | Operate a real team cache | Explain hits and changed inputs from two local build logs. Follow an output to its copies. Show a bounded hot read avoiding storage. Check pressure, repair progress and limits in one place. Document recovery and an upgrade rehearsal from a clean installation. | The [team service](TEAM_CACHE.md) passed offline log diagnosis, [capacity sampling](QUORUM_CAPACITY.md), repair and growth on one host. [RAM](ROUTER_RAM.md#shared-listener-pool-acceptance) served two owner groups through an outage. Combine [inventory](CLUSTER_DASHBOARD.md), pressure, [upgrade](TEAM_UPGRADE.md) and [stopped restore](TEAM_RESTORE.md) in one rehearsal. |
| 4 | Sustain cold writes and cheap warm reads | Run the paired workload below. Preserve every acknowledgement on strict reopen. Demonstrate bounded disk and memory under mixed fills, eviction and repair. Recover usable capacity with the router serving. | [Storage accounting](MEASURING_WRITES.md) and [retention](RETENTION_COST.md) cover individual configurations. The first [bounded turnover](QUORUM_TURNOVER.md) preserves unrelated traffic in a small trial. Integrated cost and sustained pressure are open. |
| 5 | Survive losing a machine | Run at least two routers with a metadata quorum and three distinct storage hosts. Remove a host during writes. Verify acknowledged reads, forward progress on unaffected groups, explicit refusal where policy requires it, repair, replacement, online expansion and restore from backup. | [Guest trials](GUEST_DISKS.md) share one physical failure domain. Bazel completed [delayed reads after a hit](VERIFICATION.md#deferred-bazel-downloads) through one stopped owner. Hardware qualification is open. |
| 6 | Rehearse the candidate | Freeze one supported deployment matrix. Repeat install, rollback, backup, capacity expansion, host replacement and full restart on both supported Linux architectures. Reconcile every acknowledged item and publish workload, limits, failures and remaining risks. | Blocked on earlier rows, the remaining [production gates](PRODUCTION.md) and owner selection of license terms. |

## What the trial must prove

- Use a clean workspace and a fresh output base per build. Disable uploads
  when only hits are expected. An action that executes locally cannot pass
  as a remote hit. Check target, runner, expected misses and output bytes.
- Distinguish storage from RAM. Check copies directly before cold repair
  can hide a lost write. Use a newly started frontend to count verified
  fills, resident hits and storage requests for repeated reads on different
  groups. Never infer durability or replica health from a RAM hit.
- Keep the client endpoint and the existing connection through topology
  changes. Report failures even if retry succeeds. Check concurrent progress
  inside copy windows separately from reads before and after publication.
- State the acknowledgement policy. Two local copies plus a durable repair
  obligation allow a useful outage drill. The production replication gate
  requires three independent hosts and a durable metadata quorum. Preserve
  that distinction on status screens and in recovery instructions.

## How to earn performance and scale claims

Measure the complete build against a pinned previous release or commit
with the same client, corpus, storage, resource limits, acknowledgement
policy and failure model. Include a no-cache control. Alternate order and
retain each run, including failed or slower ones. Test a real project as
well as the reproducible fixture. Report cold, warm, small edits, a hot
working set larger than RAM, and writes during repair and growth.

| User question | Required measurements |
| --- | --- |
| Is the build faster? | End-to-end wall time, verified remote hits, local fallbacks, completed bytes per second, RPC p50/p95/p99, retries and refusals. |
| What did storage cost per successful build? | [Device operations](BAZEL_DEVICE_IO.md) inside and between builds, bytes read and written, logical bytes accepted, unique new payload, metadata, staging, replication, repair, flushes, network traffic and the shutdown drain. Count a zero-ingest warm phase in absolute bytes. |
| Do hot reads add writes? | Repeated verified reads with maintenance isolated. Require zero payload refresh and zero persistent recency writes. Attribute any other writes. |
| Can a read finish while uploads compete for the disk? | Schedule reads during uploads. Count every missed arrival. Compare lock wait, device time in flight, operations per build, tail latency and completed uploads before adding hardware. |
| Can a larger team add capacity? | Hold load per storage host constant, then hold total load constant. Vary routers and groups independently. Report useful throughput, worst group headroom, p99, moved bytes, foreground interruptions and time to full redundancy. |

The standard profile has a 16 MiB object limit and the current placement
table supports at most eight groups. The [local large profile](LARGE_CLUSTER.md)
has different resource and recovery limits. Its [Bazel trial](VERIFICATION.md#persistent-large-files)
checks a 128 MiB file before and after a clean restart. An optional
[owner check](VERIFY_LOAD.md#large-action-lookup) avoids transferring
file contents during action lookup. Measure the extra owner reads when
clients download those same files and when repair competes for capacity.
The [large team profile](LARGE_TEAM.md) starts with three or six
dedicated owners and can [add another group](QUORUM_GROWTH.md#large-quorum-append)
while routers serve traffic. Single-host RPC
trials verify large action outputs, strict reopen and repair. A
[Bazel build](VERIFICATION.md#shared-fixed-roster-large-catalog) reused both
files with one owner down. Qualify sustained contention, interrupted
transfers and independent host loss for this profile.
For a returning volume, use [strict reopen](LARGE_TEAM.md#strict-restart-and-rollback).
For a permanently lost one, [rebuild the missing copy](QUORUM_REPLACE.md#replace-a-large-owner)
from the two survivors. Test that procedure under sustained load and
qualify space recovery for large files before promotion. A petabyte of unique live payload remains a design target.
