# Resumed live prefill under foreground load

`growth-resume-v1` exercises two bounded live prefill commands followed by
stopped reconciliation and restart. The cluster starts with two source triples
and appends a third triple at weight 2, for weights 1, 1, 2. The loopback
router requires all three replicas to acknowledge each write before and
after cutover. All six source owners stay online during prefill. The three
incoming stores are offline until publication.

## Run

From the repository root on Linux, use a service and example built from the
same revision with the checkpoint diagnostic. Use a private scratch filesystem,
readable procfs for child processes, and GNU `timeout`. Keep the host, CPU
allocation and scratch filesystem fixed across repetitions. Record the revision,
binary hashes, kernel, CPU allocation and filesystem with each report.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --bin forge-service --example growth-load

bin=native/service/target/release
scratch=$(mktemp -d "${TMPDIR:-/tmp}/forge-growth-resume.XXXXXX")
TMPDIR="$scratch" timeout --signal=TERM --kill-after=5s 80s \
  "$bin/examples/growth-load" "$bin/forge-service" --resume > growth-resume.json
```

Use the command exit status when accepting a report. On timeout or failure,
check that the fixture children have exited before removing the scratch
directory. The runner uses private temporary stores, an 8 KiB limit per
child output pipe, 5-second startup and membership inspection limits, an
18-second limit per prefill and a 12-second limit on `finish-growth`.
The 75-second overall deadline is cooperative. The outer timeout also
signals the process group during synchronous audit or cleanup. A filesystem
stalled in kernel I/O can delay process exit. Set a separate host or
filesystem budget for physical scratch use. Each store is configured with
32 MiB, 1,024 objects and 4,096 parts.

## Traffic and integrity

- Seed each source group with 144 deterministic moving 64 KiB objects and
  one staying 64 KiB hot read target. Run one reader and one writer per
  group, each with one outstanding RPC. Readers check the returned bytes
  and aim for a 10 ms cadence. Writers aim for 80 ms and submit up to 512
  distinct 4 KiB objects per group, alternating between moving and staying
  keys. Readers are capped at 6,144 attempts per lane. Missed ticks are
  skipped.
- Take a 500 ms baseline, keep the lanes running for both live commands,
  then take a 500 ms sample after prefill exits. Each command budgets 128
  objects and paces logical source reads at 2 MiB/s. Both must copy 128
  objects and report a continuation. Only the second must emit the
  diagnostic confirming its first inventory request used an exclusive
  checkpoint. The first staged segment must grow at least twice while
  each child is live, measured above its size at the start of that pass.
- After both commands, write and read back one additional moving object
  per source group. A stopped audit reopens all nine stores and verifies
  fixture bytes. An independent placement model checks the exact source
  union, moved rows and bytes, and the keys still needing a replica write.
  It also checks that the sum of both prefill byte counters equals the
  logical bytes already present on all three staging stores.
- Run `finish-growth` and require generation 2, three copies, and agreement
  with the stopped audit. Run `inspect-cluster` before starting the expanded
  router and compare generation, ordered ports, weights and bucket counts
  with the independent model. The same seeded moving object must read
  correctly immediately before shutdown and after restart.
- Verify acknowledged data through the new router and the expected owner
  replicas. Write and read back the reserved fresh moving and staying probes.
  Stop the services again and reopen all nine stores to check exact payloads
  and placement. The audit expects each source member to retain its own
  pre-cutover rows and all three incoming members to hold the moving union.
  It checks for unexpected rows, changed store identities, count mismatches
  and unpublished tails.

## Read the report

Each pass's `elapsed_ns` spans the command window. Its `foreground` window
is narrower, from the first to the last live increase in the first staging
segment. Require a successful operation in every lane in each overlap
window. Reports count RPCs fully contained in the window and give successful
operations and bytes, RPC and item errors, and nearest-rank p50, p95 and p99.
Use each window's own duration to calculate throughput. The top-level
`resumed` window is the 500 ms of foreground traffic after both commands.
The segment lengths are sampled file lengths, and the copy counters report
logical objects and bytes. Short windows provide few write samples.

Each pass takes fresh per-process cost samples for the authority, six source
owners and that pass's prefill child. CPU and I/O use endpoint deltas, with a
zero origin for the new child and an exit sample when available before
reaping. CPU is in coarse Linux ticks and includes other work done by each
process during the command window. Process I/O counters do not establish
physical device traffic. Memory is the maximum sampled `VmRSS` in KiB,
sampled about every 100 ms and at available endpoints. It can miss transient
peaks or lack a child exit sample. It is neither a kernel RSS high-water
mark nor a simultaneous aggregate across processes. Missing or unavailable
metrics are distinct from zero. The report has no foreground-only process
cost baseline.

`downtime_including_audit_ns` runs from shutdown initiation through the first
verified restart read. It includes the pre-finish stopped audit and the
membership inspection. Inspection is part of `startup_and_probe_ns`,
together with owner and router startup and the read. The later full audit
and fresh probes fall outside this interval.

This single-host workload covers a clean checkpoint and planned cutover with
strict acknowledgments. Persistent-media latency, crash recovery during
publication, multi-host behavior and larger layouts remain separate
[production gates](PRODUCTION.md). See also the
[live prefill procedure](VERIFICATION.md#live-prefill) and
[foreground outage workload](GROWTH_LOAD.md).

## Local evidence

Three release runs on ARM64 Linux 7.3.9 with four virtual CPUs, 4 GiB
of guest RAM and a private 2 GiB tmpfs each copied 128 objects in
each pass. The first command scanned two pages. The second started
with an exclusive cursor and scanned six. Each pass had at least 28
successful writes and 228 successful reads per source during observed
segment growth. Together the commands staged 13,889,536 logical bytes
per incoming replica.

The stopped phase scanned 1,482 source rows and reconciled 392 moving
objects totaling 19,300,352 bytes per new replica. It caught up 136
objects per trial. The final audit checked 2,664 copies on nine owners
each time. These measurements include a deliberate offline validation
step between shutdown and finish.

| Trial | Shutdown ms | Audit ms | Finish ms | Inspection, restart and probe ms | Total unavailable ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 25.5 | 341.7 | 227.3 | 148.1 | 742.5 |
| 2 | 25.7 | 334.3 | 212.5 | 144.9 | 717.3 |
| 3 | 25.7 | 370.0 | 243.0 | 148.1 | 786.8 |

These runs demonstrate a planned stop with traffic during staging.
The longer production qualification still needs persistent devices
and independent hosts.
