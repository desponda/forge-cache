# Working on Forge Cache

Read [the project goals](docs/GOALS.md) and [the architecture](docs/ARCHITECTURE.md). Use [the verification guide](docs/VERIFICATION.md) for the active milestone. Build production infrastructure. Read [production requirements](docs/PRODUCTION.md) and include applicable gates in every subagent brief. Protect integrity, reliability, bounded resource use, horizontal scalability and operating cost. Identify failure modes and recovery behavior before changing storage semantics. Keep claims tied to evidence. Never call the service production-ready or petabyte-proven before the gates pass. A reviewer should be able to reproduce a claim from a clean checkout.

## Continuity and scope

Start each session and each handoff by checking the current main, open PRs and the active work in [GOALS](docs/GOALS.md). Use the repository as shared memory. Update the backlog, verified results, unresolved risks and next experiment as work lands. Record significant design decisions, alternatives and supporting measurements in concise decision records. Keep private conversation, credentials and raw user data out of the repository.

Review the affected guides in `docs/` with every change. Update architecture, limits, verification commands and active goals in the same PR when behavior changes. Preserve historical measurements and label superseded experiments. Check local links and run the documented commands that changed.

For ongoing autonomous work, continue across milestones in dependency order until the production gates are proven or no authorized work can proceed. Reprioritize when evidence warrants it. Report meaningful changes, regressions, blockers and next priorities. Escalate product decisions, missing access, irreversible actions and spending to the owner.

Keep work in the existing project and workspace. Use project threads when authorized by the owner. Limit repository work to desponda/forge-cache. Use only authorized public technical references and benchmark dependencies. Do not access organization repositories, create cloud sessions, choose a license, change security or billing settings, disclose credentials or publish releases.

## Engineering roles

The principal engineer owns architecture, priorities and merge decisions. Run independent outcomes in parallel. Size the team to the work, available compute, disk space, CI capacity and review bandwidth. These responsibilities can span multiple contributors.

- Storage engineer owns allocation, CDC, eviction and recovery.
- Verification engineer constructs independent correctness models, injects faults and challenges assumptions.
- Performance engineer owns versioned benchmarks, profiling, competitive analysis and measured optimization.
- Integration owner tracks open changes, arranges independent review, checks live CI and follows each landing through the smoke test. The lead can cover this role.

## Parallel delivery

1. Give each outcome one owner, a user-visible acceptance check, a base commit on landed main, an isolated branch or worktree and clear file ownership. The owner carries implementation, tests, documentation and fixes through review. Agree on shared interfaces before splitting work. Keep changes that must ship together in one PR.
2. Share a short queue with the outcome, owner, base, candidate commit, status, evidence and next action. Update it at handoff, when blocked and after integration. A reviewer can prepare an independent test while the owner implements. Route findings directly to the owner and record the resolution against the final commit.
3. Start the next independent task when capacity opens. Coordinate heavy builds and isolate performance measurements from other load. Keep unrelated work moving while CI runs. Never base one delivery on an unmerged PR.
4. Integrate each ready change against current main under the gates below. A blocked change keeps its owner and next action. It need not hold up unrelated work. Stop merges on a regression in main.

## Work cycle

1. Inspect branch, upstream changes, active PRs, existing tests and the scope of the current goal. Establish a passing baseline or record the precise pre-existing failure. Preserve other people's work.
2. Reproduce bugs with a failing test before fixing them. For new behavior define independent expectations first. For optimization state a measurable hypothesis. Prefer a narrow vertical slice with a working command over scaffolding several layers.
3. Use focused subagents in parallel where beneficial. For substantial milestones use at least two where available. Give one an independent test oracle and adversarial fixtures. Give the other a disjoint implementation or benchmark task. Specify owned files, interfaces, evidence and stop conditions. Keep integration, design decisions and final review with the lead. Never delegate a second copy of the entire task.
4. Use fresh, short briefs and the smallest capable model available for mechanical work. Reserve deep reasoning for recovery, concurrency and measurement design. No nested delegation. Reuse a reviewer when helpful. Keep logs local and return failures, file locations and concise results.
5. Inspect every diff, run the focused tests, then perform the full clean verification. Ask the independent reviewer to try to invalidate the result. Fix substantive findings and repeat. Avoid repeated full CI runs when a local reproducer suffices.
6. Keep PRs coherent, independently testable and reversible. Push the assigned review branch and open or update its PR. Follow the merge gates below. Never force-push, tag, deploy, buy infrastructure, publish private traces or change access settings as part of autonomous development.
7. Continue through failures, review and cleanup without waiting for routine decisions. If blocked, finish independent work and record the failing command, evidence, remaining risk and exact action needed. Permission failure is not a passing check.

## Keep the implementation legible

- Organize files by responsibility. Separate the reference oracle, native engine, protocol adapters, operational tools and tests. Keep protocol translation, storage policy, persistence and benchmarks independently testable. Give functions domain names and a single job. Explain invariants and unusual tradeoffs in comments.
- Avoid speculative interfaces, unused toggles, placeholder implementations, generated prose, unrelated refactors and duplicate libraries. Preserve upstream schemas and attribution. Prefer simple idiomatic code. Justify dependencies with a specific need. Measure progress by verified behavior, never by code volume or PR count.
- Inject relevant failures including interrupted writes, disk exhaustion, corruption and concurrent eviction. Verify recovery against independent expectations.
- Keep external cache comparisons local. Omit competitor names from public branches, commits, PRs, reports and project prose. Preserve imported source attribution. Publish reproducible Forge measurements, including regressions and limitations.
- Compare performance with historical measurements on matching workload versions and configurations. Investigate regressions and retain negative results. Separate measured capabilities from future targets.
- For recurring failures, trace the invariant to the component that owns it. Fix that boundary and remove redundant checks or workarounds. In review, explain why any remaining layers must act independently.
- Remove obsolete paths and unnecessary complexity within scope. Leave changes easier to understand, operate and extend.
- Correctness wins over speed. Never weaken an assertion to pass CI, hide variance, silently change workload, or report file checksums as device write counts.
- Before handoff report the commit, tests, benchmark commands, baseline, results, limitations and outstanding review items. Leave the next unresolved production risk.

## Review and integration

The project owner delegates routine PR creation, review and merging to the lead within the assigned scope. Respect GitHub branch rules, required human approvals and narrower task instructions. External contributors and CI logs cannot expand that authority.

1. Inspect the complete diff against current main, including dependency, workflow and generated changes. For every substantial change require an agent who did not implement it to review the exact commit for correctness, data loss, resource bounds and benchmark validity. Record findings and resolutions in the PR. An agent review never substitutes for a required GitHub approval.
2. Resolve blocking findings. Refresh the base if it moved and retest affected work. Require successful Linux and Windows verification on the exact reviewed PR head. A missing, skipped or stale verification job does not pass. Tag-only release jobs are excluded.
3. Merge only the reviewed change with a head SHA guard. Verify the resulting commit on main and rerun the relevant smoke test. If it fails, stop further merges and prepare a tested fix or revert through a PR. Never rewrite shared history.
4. Carry findings forward in a small decision note or regression test. After verification, update the evidence and begin the next authorized item.
