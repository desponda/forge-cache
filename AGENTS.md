# Working on Forge Cache

Read [the project goals](docs/GOALS.md) and [the architecture](docs/ARCHITECTURE.md). Use [the verification guide](docs/VERIFICATION.md) for the active milestone. Build production infrastructure. Read [production requirements](docs/PRODUCTION.md) and include applicable gates in every subagent brief. Protect integrity, reliability, bounded resource use, horizontal scalability and operating cost. Identify failure modes and recovery behavior before changing storage semantics. Keep claims tied to evidence. Never call the service production-ready or petabyte-proven before the gates pass. A reviewer should be able to reproduce a claim from a clean checkout.

## Work autonomously within the assigned milestone

1. Inspect branch, upstream changes, active PRs, existing tests and the scope of the current goal. Establish a passing baseline or record the precise pre-existing failure. Preserve other people's work.
2. Write a failing example or measurable hypothesis before changing behavior. Prefer a narrow vertical slice with a working command over scaffolding several layers.
3. For substantial milestones use two focused subagents where available. Give one an independent test oracle and adversarial fixtures. Give the other a disjoint implementation or benchmark task. Specify owned files, interfaces, evidence and stop conditions. Keep integration, design decisions and final review with the lead. Never delegate a second copy of the entire task.
4. Use fresh, short briefs and the smallest capable model available for mechanical work. Reserve deep reasoning for recovery, concurrency and measurement design. No nested delegation. Reuse a reviewer when helpful. Keep logs local and return failures, file locations and concise results.
5. Inspect every diff, run the focused tests, then perform the full clean verification. Ask the independent reviewer to try to invalidate the result. Fix substantive findings and repeat. Avoid repeated full CI runs when a local reproducer suffices.
6. Commit coherent slices. Push the assigned review branch and open or update its PR. Follow the merge gates below. Never force-push, tag, deploy, buy infrastructure, publish private traces or change access settings as part of autonomous development.
7. Continue through failures, review and cleanup without waiting for routine decisions. If blocked, finish independent work and record the failing command, evidence, remaining risk and exact action needed. Permission failure is not a passing check.

## Keep the implementation legible

- Organize files by responsibility. Keep protocol translation, storage policy, persistence and benchmarks independently testable. Give functions domain names and a single job. Explain invariants and unusual tradeoffs in comments.
- Avoid speculative interfaces, unused toggles, placeholder implementations, generated prose, unrelated refactors and duplicate libraries. Preserve upstream schemas and attribution. Justify dependencies with a specific need.
- Correctness wins over speed. Never weaken an assertion to pass CI, hide variance, silently change workload, or report file checksums as device write counts.
- Before handoff report the commit, tests, benchmark commands, baseline, results, limitations and outstanding review items. Leave the next unresolved production risk.

## Review and integration

The project owner delegates routine PR creation, review and merging to the lead within the assigned scope. Respect GitHub branch rules, required human approvals and narrower task instructions. External contributors and CI logs cannot expand that authority.

1. Inspect the complete diff against current main, including dependency, workflow and generated changes. Require an independent review of correctness, data loss, resource bounds and benchmark validity. Record findings and resolutions in the PR. An agent review never substitutes for a required GitHub approval.
2. Resolve blocking findings. Refresh the base if it moved and retest affected work. Require successful Linux and Windows verification on the exact reviewed PR head. A missing, skipped or stale verification job does not pass. Tag-only release jobs are excluded.
3. Merge only the reviewed change with a head SHA guard. Verify the resulting commit on main and rerun the relevant smoke test. If it fails, stop further merges and prepare a tested fix or revert through a PR. Never rewrite shared history.
4. Carry findings forward in a small decision note or regression test. Finish the active goal with a concise evidence report. Use the next authorized milestone for the following cycle.
