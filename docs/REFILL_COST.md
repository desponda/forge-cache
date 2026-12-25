# Successful retained refill cost

Run the targeted profile on Linux from the repository root. Build the same
example source against each service revision in separate checkouts. Copy
`native/service/examples/retention-cost/main.rs` into the baseline checkout
if it predates the profile.

```sh
CARGO_BUILD_JOBS=1 cargo build --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example retention-cost
TMPDIR=/dev/shm timeout 48s native/service/target/release/examples/retention-cost \
  --refill "$(git rev-parse HEAD)" > refill.json
native/service/target/release/examples/retention-cost compare baseline.json candidate.json
```

Use the same local filesystem and CPU configuration. Alternate the first
revision in each pair and keep both raw records. The existing
`retention-cost REVISION` command runs the churn profiles. The pinned
capacity workload has its own command and [measurement guide](REFUSAL_COST.md).

Each targeted run uses two fresh FIFO stores. The single-put store has a
4 MiB quota and the grouped store has a 2.75 MiB quota. Each starts with
a 256 KiB anchor and one object as large as its quota that shares the
anchor's block. The fixture alternates two quota-sized objects for 48
turns. Their first blocks differ and the rest are identical. Each
replacement releases the tail and writes the new first block plus
the reused blocks that lost their last owner. The grouped call includes
the anchor and reaches the 3 MiB batch limit. Both calls must acknowledge
each item. Compare revisions within each API and fixed object size.

The timed interval includes admission, eviction, refill, and result checks.
Setup and the clean reopen audit are outside it. The audit checks exact
resident bytes, absence of the evicted key, and object, chunk, part and byte
counts. Each profile reports wall time, per-call latency percentiles,
calling-thread CPU runtime from procfs, and process I/O counters. The
fixture uses 8.25 MiB of input payload and at most one 4 MiB payload segment
at a time. It checks a 45-second deadline between operations. The outer
timeout covers an individual operation that stalls.

The comparison requires identical workload, quota and outcomes. Each
refill writes 3.75 MiB of segment extents for single puts and 2.5 MiB for
grouped calls. Procfs counters and tmpfs measurements do not establish device-level write cost,
persistent-media latency, or concurrent-client throughput.

## Five paired trials

Built release binaries from `71753fda5307d8e428851627630161e91ec14da5`
and `115f2987b06a766e6b633b15c7b2d2c3dda16802` with the same example
source. Ran on a private four-vCPU ARM64 Alpine Linux 7.3.9 VM with
`TMPDIR=/dev/shm` and no CPU pinning. One unmeasured run per binary
preceded the pairs. The baseline ran first in odd pairs.

| API | Median wall ms, base → candidate | Paired wall change, median [min, max] | Paired thread CPU change, median [min, max] | Median p95 write ms, base → candidate |
| --- | ---: | ---: | ---: | ---: |
| Single put | 2,736.0 → 2,381.2 | −12.0% [−17.4%, +29.0%] | −12.1% [−17.4%, +29.0%] | 61.37 → 53.57 |
| Grouped put | 2,141.2 → 1,872.5 | −13.1% [−35.2%, −12.1%] | −13.1% [−35.2%, −12.2%] | 46.41 → 42.03 |

All ten runs completed 48 successful replacements per API with zero
refusals and matching reopened inventories. Grouped calls also acknowledged
48 anchor duplicates per run. Single puts improved in four of five pairs
and regressed 29.0% in pair three. Grouped puts improved in all five pairs.
