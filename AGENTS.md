# Working on Forge Cache

Read [the project goals](docs/GOALS.md) and [the architecture](docs/ARCHITECTURE.md). Use [the verification guide](docs/VERIFICATION.md) for the active milestone. Treat this repository as a public engineering portfolio. A reviewer should be able to reproduce a claim from a clean checkout.

## Work autonomously within the assigned milestone

1. Inspect branch, upstream changes, active PRs, existing tests and the scope of the current goal. Establish a passing baseline or record the precise pre-existing failure. Preserve other people's work.
2. Write a failing example or measurable hypothesis before changing behavior. Prefer a narrow vertical slice with a working command over scaffolding several layers.
3. For substantial milestones use two focused subagents where available. Give one an independent test oracle and adversarial fixtures. Give the other a disjoint implementation or benchmark task. Specify owned files, interfaces, evidence and stop conditions. Keep integration, design decisions and final review with the lead. Never delegate a second copy of the entire task.
4. Use fresh, short briefs and the smallest capable model available for mechanical work. Reserve deep reasoning for recovery, concurrency and measurement design. No nested delegation. Reuse a reviewer when helpful. Keep logs local and return failures, file locations and concise results.
5. Inspect every diff, run the focused tests, then perform the full clean verification. Ask the independent reviewer to try to invalidate the result. Fix substantive findings and repeat. Avoid repeated full CI runs when a local reproducer suffices.
6. Commit coherent slices. When authorized, push only the assigned review branch and update its PR. Never force-push, merge, tag, deploy, buy infrastructure, publish private traces or change access settings as part of autonomous development.
7. Continue through failures, review and cleanup without waiting for routine decisions. If blocked, finish independent work and record the failing command, evidence, remaining risk and exact action needed. Permission failure is not a passing check.

## Keep the implementation legible

- Organize files by responsibility. Keep protocol translation, storage policy, persistence and benchmarks independently testable. Give functions domain names and a single job. Explain invariants and unusual tradeoffs in comments.
- Avoid speculative interfaces, unused toggles, placeholder implementations, generated prose, unrelated refactors and duplicate libraries. Preserve upstream schemas and attribution. Justify dependencies with a specific need.
- Correctness wins over speed. Never weaken an assertion to pass CI, hide variance, silently change workload, or report file checksums as device write counts.
- Before handoff report the commit, tests, benchmark commands, baseline, results, limitations and outstanding review items. Leave one clear next experiment.
