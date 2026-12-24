# Reclaim economics model

This Rust example compares bounded FIFO with a shared-aware victim score on the same ordered trace. The hypothesis is that preferring a feasible victim with more last-owner bytes can reduce eviction churn when the retained objects share chunks. The same score can discard valuable large objects when reuse shifts toward them.

Run from the repository root with the pinned, locally available Rust dependencies.

    cargo test --locked --offline --no-default-features --manifest-path native/Cargo.toml --example reclaim_economics
    cargo run --locked --offline --release --no-default-features --manifest-path native/Cargo.toml --example reclaim_economics

The program uses four in-memory shard arenas of 48 aligned 4 KiB blocks. It opens no stores or listeners. It checks every replay transition by rebuilding reference counts and checking for overlapping extents from the surviving manifests. Five focused tests cover gap and tail geometry, a feasible ninth candidate forbidden by the window, repeated and shared references, writes caused by losing a chunk needed by the incoming object, and the paired trace outcomes. Two release invocations on macOS ARM64 produced identical output.

## Workload and policy

Warm each shard with four thin manifests that share one four-block prefix and have one private block each. Then add ten wide manifests with one private four-block chunk each. This fills all 48 blocks. Warmup state survives into the measurement. Warmup reads and writes are excluded from the counters.

The four shards receive 24, 16, 8 and 4 turns, interleaved in shard order until each reaches its limit. Each turn first requests a previously unseen private one-block object, then probes a warmup object. Thin reuse cycles over the four thin objects. Wide reuse cycles over the ten wide objects. These fixed sequences require no random seed. Each policy receives the same 104 requests per trace. Chunk identifiers are local to a shard. A hit changes neither age nor data. A miss attempts to admit the object, with append preferred over the lowest fitting interior gap. There is at most one eviction per miss.

When the missing chunks do not fit, both policies can examine the eight oldest manifests. A candidate is feasible only if the missing chunks fit in one span after deletion. Reference counts include repeated parts. A chunk becomes free when the victim holds all of its remaining references. If the incoming manifest needs a lost chunk, that chunk is counted in the new placement demand. FIFO takes the first feasible candidate. Shared-aware examines the whole window and ranks feasible victims by last-owner blocks, then by the larger of tail growth or the largest touched interior gap, then by smaller incoming placement demand. Ties preserve FIFO order. If no candidate fits, the admission is refused without mutation.

## Results

Each row totals all four shards. Scan work reports examined candidates, manifest parts in those candidates, and arena positions checked for initial and hypothetical placement. The part count describes the inspected manifests. It excludes repeated comparisons inside reference checks and the independent audit.

| Trace | Policy | Hits / 104 | Refusals | Evictions | Candidates | Candidate parts | Arena positions | Writes / compulsory |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Thin reuse | FIFO | 36 | 0 | 29 | 29 | 45 | 4,656 | 1.31× |
| Thin reuse | Shared-aware | 52 | 0 | 13 | 104 | 156 | 7,488 | 1.00× |
| Wide reuse | FIFO | 36 | 3 | 38 | 62 | 78 | 6,240 | 2.00× |
| Wide reuse | Shared-aware | 8 | 5 | 57 | 496 | 706 | 28,416 | 4.00× |

All space columns below are in 4 KiB blocks. Logical eviction sums manifest lengths and charges repeated references. Last-owner release counts unique physical extents. Tail growth sums increases in the allocatable suffix. Touched gap sums each eviction's largest interior run that includes newly freed blocks. Those spans may include old holes and can be counted again by later evictions. Immediate reuse is the number of just-released blocks used by the same admission. Interior and tail writes also include placements into previously free space. The compulsory denominator is 52 blocks, the unique newly demanded payload in an unlimited cache with the same warmup. Read the modeled write amplification alongside refusals because a rejected write contributes no placed blocks.

| Trace | Policy | Logical evicted | Last-owner released | Tail growth | Touched gap | Immediately reused | Gap written | Tail written |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Thin reuse | FIFO | 132 | 68 | 0 | 68 | 29 | 68 | 0 |
| Thin reuse | Shared-aware | 52 | 52 | 0 | 52 | 13 | 52 | 0 |
| Wide reuse | FIFO | 156 | 108 | 7 | 114 | 60 | 97 | 7 |
| Wide reuse | Shared-aware | 233 | 209 | 16 | 236 | 129 | 193 | 15 |

The busiest shard receives 46.2% of requests in both traces. Thin reuse writes per shard are 28, 20, 12 and 8 blocks under FIFO, and 24, 16, 8 and 4 under shared-aware. The highest write shares are 41.2% and 46.2%. Wide reuse writes are 52, 40, 8 and 4 under FIFO, versus 80, 68, 40 and 20 under shared-aware. The maximum share falls from 50.0% to 38.5% as total modeled writes double. The program prints per-shard hits, candidate scans, evictions and writes so the share can be read alongside that change in absolute load.

Thin reuse benefits from keeping the four thin objects while deleting wide objects in fewer admissions. It reduces modeled writes from 68 to 52 blocks while examining 75 extra candidates. Wide reuse is the negative case. Preferring large exclusive extents repeatedly removes requested wide objects, even though the ownership and placement estimates are correct. It falls from 34.6% to 7.7% hits, increases refusals from three to five and doubles modeled writes. A score based on freed space can therefore prioritize the wrong objects even when all of those freed bytes are eligible for reuse.

## Limits

This is an aligned in-memory allocation model. Its complete view of free blocks can join any adjacent known holes. The [tracked store's placement rules](decisions/0005-offline-eviction.md) are more restrictive. The model omits action pins, index space, chunking, compaction, replica writes, concurrent admission, and failures. The write metric counts modeled payload placements, including rewrites after eviction. It cannot establish device amplification or runtime scan latency. Use real build traces and the actual store to determine how often the model's predicted extents remain reusable and whether the gain justifies scan work.
