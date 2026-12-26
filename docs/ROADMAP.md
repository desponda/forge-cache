# Roadmap to the first release candidate

A team should be able to try Forge on a laptop, see a second build reuse its
outputs, and understand exactly what happens when a disk disappears. The
same client configuration should keep working when the team adds capacity.
The first public target is a Linux Bazel remote cache. Execution scheduling
and new build-system integrations wait until the cache qualifies.

**Current decision** — pre-production. Use isolated test data on a trusted
host. The [production gates](PRODUCTION.md) govern promotion. Local loopback,
multiple guest kernels and independent hardware are three different levels
of evidence. A passing trial qualifies only the configuration it ran.

## Build order

Finish the first open row before promoting the next. Storage, client and
verification work can proceed in parallel on separate branches. Merge
evidence with each change and leave the next failing check here. A feature
counts toward a profile only if it works with the other features in that
profile.

| Order | Outcome | Evidence required to close it | State |
| --- | --- | --- | --- |
| 1 | Replace a failed volume without stopping the router | Keep verified reads and writes moving during copy, reject incomplete action results, interrupt and resume or restore, drain the repair queue and reopen on the new volume. | [Local recovery](REPLACE_LIVE.md) in verification |
| 2 | See it work in one command | Start an isolated Linux trial. Verify Bazel hits and output bytes through owner loss, an edit, live replacement, expansion and strict reopen. Check the assigned copies directly. | [Run `./try-forge`](FIRST_BUILD.md#try-forge-cache). The [Rust runner passed](VERIFICATION.md#combined-bazel-recovery-trial) on ARM64 Linux ext4. The shell launcher passed its smoke test. A full Linux run through the launcher remains open. |
| 3 | Operate a real team cache | Explain hits and changed inputs from two local build logs. Follow an output to its copies. Show a bounded hot read avoiding storage. Check pressure, repair progress and limits in one place. Document recovery and an upgrade rehearsal from a clean installation. | [First build](FIRST_BUILD.md) includes [offline log diagnosis](CACHE_DIAGNOSIS.md#compare-two-builds-offline). A combined trial with [inventory](CLUSTER_DASHBOARD.md), [RAM](ROUTER_RAM.md), pressure and upgrade recovery remains open. |
| 4 | Sustain cold writes and cheap warm reads | Run the paired workload below. Preserve every acknowledgement on strict reopen. Demonstrate bounded disk and memory under mixed fills, eviction and repair. Recover usable capacity with the router serving. | [Storage accounting](MEASURING_WRITES.md) and [retention](RETENTION_COST.md) cover individual configurations. Integrated cost and pressure are open. |
| 5 | Survive losing a machine | Run at least two routers with a metadata quorum and three distinct storage hosts. Remove a host during writes. Verify acknowledged reads, forward progress on unaffected groups, explicit refusal where policy requires it, repair, replacement, online expansion and restore from backup. | [Guest trials](GUEST_DISKS.md) share one physical failure domain. Hardware qualification is open. |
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
| What did storage pay? | Device bytes read and written, logical bytes accepted, unique new payload, metadata, staging, replication, repair, flushes, network traffic and the shutdown drain. Count a zero-ingest warm phase in absolute bytes. |
| Can a popular artifact wear out the disk? | Repeated verified reads with maintenance isolated. Require zero payload refresh and zero persistent recency writes. Attribute any other writes. |
| Can a larger team add capacity? | Hold load per storage host constant, then hold total load constant. Vary routers and groups independently. Report useful throughput, worst group headroom, p99, moved bytes, foreground interruptions and time to full redundancy. |

The standard profile has a 16 MiB object limit and the current placement
table supports at most eight groups. The [large profile](LARGE_CLUSTER.md)
has different resource and recovery limits. The [shared catalog](QUORUM.md)
is a separate deployment. Qualify one combined deployment before claiming
these capabilities together. A petabyte of unique live payload remains a
design target. Neither a byte projection nor a process count proves it.
