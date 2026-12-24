# Foreground load during resilient growth

Run from the repository root on Linux with the locked Rust dependencies
available locally. Build the service from a revision with
`FORGE_PREFILL_DEFER=1` support. The benchmark uses the service's
[live prefill procedure](VERIFICATION.md#live-prefill) with a stopped source
and continuous foreground traffic.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example growth-load
native/service/target/release/examples/growth-load native/service/target/release/forge-service
```

Add `--healthy-control` after the service path to keep all six source owners
online and use ordinary prefill. Use the same service build, host and
filesystem when comparing runs. A revision predating the defer flag can run
the healthy control.

## Workload

Two triples of standard owners, one two-ack router and three offline staging
directories start on a trusted loopback host. Each source group has 144
moving 64 KiB seed objects plus a staying 64 KiB read target. The example
generates both bytes and digests locally. It derives expected moves by fully
sorting the placement ranks for each group and applying the 1, 1, 2 weight
split.

Four lanes run together, one reader and one writer per source group. Readers
verify exact payloads. Writers submit distinct 4 KiB objects alternating
between moving and staying buckets. Each lane has a single outstanding RPC.
After a healthy baseline window, the example stops the first owner in group
zero and keeps it down for the whole prefill invocation. The report must
count exactly one deferred source. Prefill has a 144-object budget and a
1 MiB/s logical source limit. Two increases observed
in the first staging member's segment while the prefill child is still alive
bound the overlap sample. That window must contain successful reads and
acknowledged writes in both groups.

The owner returns on its original directory and port while traffic is still
running. After draining foreground calls, the example writes two additional
moving objects that the completed live pass could not have copied. It checks
the returning owner directly for every acknowledged group-zero foreground
write before shutting down. After offline `finish-growth`, it restarts all
nine owners and the router and verifies every acknowledged payload through
the router and directly on all three expected current replicas. The incoming
triple must miss all staying objects. A failed write can leave a valid copy,
so the reported migration count may include unacknowledged attempts. Every
extra moved object must account for one 4 KiB foreground payload.

Stores use private disposable directories under `TMPDIR`, each with a 32
MiB payload quota. A lane has a maximum of 256 fresh writes or 6,144 reads.
RPCs have a two-second deadline. The full run has a 75-second deadline and
caps each child's stdout and stderr at 8 KiB. The runner reaps its direct
children and cleans up on error and on SIGINT or SIGTERM.

## Reading the result

A successful invocation prints one JSON line. It records successful bytes,
RPC and item errors, and nearest-rank p50, p95 and p99 for successful calls
per source group and operation. Window statistics include calls that start
and finish inside the named window. The overall foreground window includes
the drain. The owner outage window runs from its observed exit to its
restarted readiness announcement. The first and last staging file lengths
witness copy progress. They do not measure device writes.

`cutover.downtime_ns` starts just before signaling the original router to
stop and ends with the first verified read of a moved object through the
expanded router. It includes shutdown, stopped reconciliation and startup
with a successful probe. The report includes each component and keeps the
complete post-start audit outside the downtime measurement. The interval bounds the
planned service interruption at these observed endpoints. It does not infer
the exact first failing instant.

The fixture compares a single-host maintenance rate and deterministic
workload. Foreground latency includes client work and varies with scheduling,
filesystem and cache warmth. Treat percentiles from short windows as samples.
The run does not exercise independent hosts, physical media, concurrent
maintenance, or crash during cutover.

## Reference run

On ARM64 Alpine Linux 7.3.9 with tmpfs and release service commit
`a5213029a874b6f09253f257a0c8b33ff0f1326b`, the outage run deferred one
source and copied 144 objects. During the 5.71-second observed copy window,
each group served 570 verified reads and acknowledged 72 writes with zero
foreground errors. Read p99 was 2.56 and 2.69 ms by group. Write p99 was
2.82 and 2.85 ms. Stopped reconciliation caught up 270 objects in 362 ms.
The complete cutover interval was 531 ms, and the post-restart audit
verified 538 acknowledged objects.

## Paired smoke observation

At 2754f55 on ARM64 Linux 7.3.9, four virtual CPUs and 4 GiB RAM with tmpfs, one release outage trial followed by one healthy control verified 540 acknowledged objects each. Both staged 144 objects and caught up 270 more. During the outage the two groups completed 1,770 foreground reads and 222 writes with no errors. The subset overlapping observed copy activity completed 1,144 reads and 142 writes. Shutdown through restart probe took 515 ms during the outage trial and 501 ms in the control. The stopped member had rejoined before cutover. These are two observations with a fixed order and small data set. They establish neither production downtime nor a latency difference.
