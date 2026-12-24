# Goals and acceptance criteria

Deliver a production-grade Linux CAS for Bazel and native builds, horizontally scalable to petabytes. [Production requirements](PRODUCTION.md) govern every milestone. Keep builds correct under pressure. A popular artifact should stay in place when read.

## Current status and next work

M0 verified Bazel HTTP and gRPC within the documented scope. M1 [bounded payload storage](https://github.com/desponda/forge-cache/pull/5) landed at `6bd83c4` with 30 tests, cold, warm and edited Bazel builds on HTTP and gRPC, and five benchmark trials per storage mode. M1.1 [repository layout](https://github.com/desponda/forge-cache/pull/6) landed at `7f4a3f8`. Follow the [verification guide](VERIFICATION.md) for current commands. The single-host reference is for trusted use. Object and part limits bound live row counts. Temporary space and physical allocation remain outside the quota.

## Engineering targets

These are objectives. Use the [production gates](PRODUCTION.md) to evaluate them.

- Zero incorrect successful reads, zero read-triggered payload writes and zero persistent recency updates on hits.
- Lower NVMe write amplification than competitive baselines, effective deduplication across build generations and competitive p95 and p99 latency under sustained churn.
- Explicit memory limits, deterministic recovery with measured duration and at least 80% linear scaling efficiency under fixed latency and error budgets.
- Explain each artifact and write category through inventory and telemetry. Make installation and operation reproducible from a clean environment.

## M2 · Active backlog

1. [Benchmark v2](https://github.com/desponda/forge-cache/pull/8) separates fixed requests, repairs and close costs. All five pairs admitted 5,905,935 mixed bytes per run. Process write calls accepted 17,355,128 bytes in whole mode and 18,158,120 with CDC before close. Host writes remain unknown. The [audit](https://github.com/desponda/forge-cache/pull/7#issuecomment-8015255344) found unbounded metadata for empty objects and 95 action misses in 96 probes. The reference now caps objects and parts. Measure selective invalidation next.
2. The [Rust REAPI service](decisions/0004-rust-reapi.md) uses native CDC and a transactional binary index. Prioritize end-to-end measurements with identical protocol clients. ByteStream and ActionCache support the Bazel file replay. The [verified read and admission workloads](VERIFICATION.md#verified-native-reads) separate single-object reads, bulk writes and singleton latency. The [native Helm chart](../deploy/helm/forge-cache/README.md) targets one trusted loopback service with a dedicated volume. [Concurrent uploads](VERIFICATION.md#concurrent-singleton-uploads) now share durable commits under contention. Investigate latency outliers and test concurrent builds. Cluster lifecycle and failure-domain tests remain open. Keep the Node oracle and the [earlier Rust experiment](decisions/0002-native-cas.md) separate. [Process-loss checks](VERIFICATION.md#native-process-loss) cover grouped publication and reopen. Next inject disk exhaustion and faults at explicit sync boundaries. The new store needs bounded eviction, inventory and write accounting before sustained churn.
3. Measure each supported operation against pinned external baselines. Target lower latency and resource use per verified request. Match hardware, workload, durability and capacity. Record weak cases, throughput, tail latency, resource use, host writes, deduplication, hit rates, recovery time and operator effort. Keep unsupported comparisons open.

Preserve zero read-triggered payload refresh writes, CDC, revision-consistent queryable inventory, standard REAPI and native build integration. The open-source distribution goal depends on owner license selection. Scaling across independent failure domains remains unproven.

## M1 · Original acceptance criteria for bounded storage

Start from the integrated HTTP and gRPC cache on main. Keep the reference implementation in Node and SQLite for this milestone. Prove the contract before considering a Rust rewrite.

A reviewer should be able to replay a build that repeatedly reads a hot library while cold artifacts fill the cache, watch the inventory change, restart the cache and retrieve the expected bytes. Include a small deterministic demo using the same code paths as the server.

- Add an explicit, configurable budget for **unique live chunk payload bytes**. Keep the default documented. Reject a single object larger than the configured cap without losing existing entries. Report payload, metadata and measured disk footprint separately.
- Evict logical objects under pressure. Preserve shared chunks until their last reference disappears. Never return a stale action hit with unavailable outputs. A conservative action invalidation strategy is acceptable if documented and measured.
- Verify each committed mutation against an independent reference model. Cover repeated chunks, duplicate puts, AC replacement, empty objects, shared owners, failed commits, capacity boundaries and restart. Include a deterministic seed in failures.
- Cache hits cause zero application payload refresh writes and zero synchronous persistent recency updates. Prove this with instrumented write paths and an independent read-only check. Bound the memory used for popularity tracking.
- Show quota, live bytes, evictions and shared space in a revision-consistent inventory. An independent audit must reconcile manifests with stored chunks. Make unknown provenance visible.
- Compare CDC with whole-object storage on identical traces. Meet the evidence requirements in [Verification](VERIFICATION.md). Include at least one workload where CDC costs more than it saves. Report tradeoffs honestly.
- On Linux prove cold execution and warm remote reuse over both Bazel HTTP and gRPC with matching output bytes. Add a changed-input case that produces the new output. Rerun the existing test suite and CI.
- Supply a readable PR with reproduction instructions, an independent review and resolved critical findings. Report any missing evidence explicitly. Merge through the review gates in AGENTS.md and verify main. Releases are separate.

## Roadmap from M2 onward

M2 and the file-output portion of M3 are in progress. M4 through M8 are planned.

| Phase | Question to answer | Exit evidence |
| --- | --- | --- |
| M2 · Storage engine | Does a Linux-native layout reduce write amplification under pressure? | Compare the reference, candidate and a pinned external cache on the same versioned trace, capacity and durability settings. Include allocator overhead, tail latency and host writes. |
| M3 · Interoperability | Which clients can use the cache unchanged? | Versioned REAPI capability matrix, real Bazel clients, ByteStream recovery, missing outputs and directory tests. |
| M4 · Crash recovery, bounds and access | Can shared users trust the service after faults? | Authentication, tenant isolation, bounded admission, corruption handling, crash tests and recovery runbooks. |
| M5 · Distributed CAS | Can storage grow without downtime? | Sharded metadata, verified placement, fault injection, inventory consistency, expansion and repair under load. |
| M6 · Qualification | Which deployment profiles meet the release gates? | Hardware-backed endurance, scale-out, soak, upgrade, rollback and operator evidence. Publish verified limits. |
| M7 · Native builds | Can an unmodified CMake project reuse safe compile results across clean checkouts? | Clang launcher, Ninja fixture, header and toolchain invalidation, local fallback on uncertain inputs. |
| M8 · Distributed execution | Can isolated workers recover without changing results? | Lease expiry, worker loss, reproducible outputs, locality experiment and traceable scheduling decisions. |

Choose subsequent work based on evidence. Do not claim production readiness or superiority to another cache from a synthetic microbenchmark.
