# Cost of a refused replacement

Build the example on Linux with procfs mounted. Use a private, local
temporary directory with room for the payloads and their indexes. Build
outside the timed runs.

```sh
CARGO_BUILD_JOBS=1 cargo build --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example refusal-cost
native/service/target/release/examples/refusal-cost pin > refusal-pin.jsonl
native/service/target/release/examples/refusal-cost depth > refusal-depth.jsonl
```

Omitting the profile argument still runs `pin`. The pin profile emits six
JSON records. It tests one pinned 4 KiB resident with action tracking and
the same store without ownership tracking. Each mode tries an eligible
single chunk, a 4 MiB input at the replacement limit, and an input one
byte above that limit. The records distinguish capacity refusals from
eligible operations that require ownership tracking.

The `depth` profile emits one JSON record with `workload` set to
`four_candidate_capacity`. Four distinct 256 KiB residents fill the
1 MiB payload quota. The request needs two new 256 KiB chunks. Object
and part quotas have headroom, and the owned store has zero actions.
The first three candidates are interior extents and the last is at the
tail. Each can release only one chunk. Every attempt must offer all
four candidates in order and return `Full`. The example checks the
complete physical segment, each resident's exact bytes and unpinned
ownership, and absence of the refused digest. It repeats those checks
after reopening and rebuilding ownership before printing the report.

Each record covers one 2.5-second window. Setup, warmup, auditing and
reopening are outside the window. `thread_cpu_ns` comes from the calling
thread's scheduler runtime in `/proc/thread-self/schedstat`.
`wall_ns_per_attempt` includes scheduling and synchronous call time.
Windows check their deadline between operations, so a slow operation
can extend a window. Input buffers and payload quotas are fixed. Run
one process at a time and compare like profiles with the same source,
build options, host and storage. Check offered counts and outcomes
before comparing timings. The measured scope is synchronous
single-process refusal cost on local storage.
See the broader [retention cost workload](RETENTION_COST.md).
