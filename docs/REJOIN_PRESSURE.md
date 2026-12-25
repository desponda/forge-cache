# Repair during sustained authority uploads

`rejoin-load --pressure` tests whether automatic repair can make progress while two ByteStream writers occupy the authority's shared transfer budget. At baseline `8492a6343fc56785333bb9388a4400912863030a`, the worker checks for three free transfer permits before starting a repair. The candidate's nonblocking admission requires two free permits, consumes one, and leaves one spare at admission. The authority has four transfer slots. The workload exercises automatic recovery.

## Run a paired comparison

Use ARM64 Linux and release service binaries from separate baseline and candidate checkouts. Build the integrated driver once and use it with both binaries. Set `TMPDIR` to a private directory on the same 2 GiB tmpfs for every invocation.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example rejoin-load
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --example rejoin-load
bench=native/service/target/release/examples/rejoin-load
"$bench" "$baseline" --pressure > baseline-1.jsonl
"$bench" "$candidate" --pressure > candidate-1.jsonl
```

Set `baseline` and `candidate` to absolute paths. Run six or more pairs, alternate which binary runs first, and keep the raw JSONL for every attempt. Record the two revisions, Rust version, kernel, CPU, RAM, filesystem and host contention. Match workload fingerprints and compare paired deltas, medians and ranges. The existing driver applies a 48-second run deadline and supervises all children.

## Schedule and bounds

The fixture starts two edges, an authority and six standard owners in two groups. It stops one group 0 owner and requires acknowledgement of 96 distinct 32 KiB writes through both edges. The authoritative queue must contain exactly `[96, 0]`, and each edge must confirm a degraded acknowledgement.

Two clients then upload directly to the authority, targeting healthy group 1. Each has one outstanding RPC and sends a 256 KiB object in eight 32 KiB frames spaced 120 ms apart. The fixture waits until both streams have yielded their fifth frame to the client transport before restarting the group 0 owner. It observes a six-second interval after readiness and the starting counter sample. The two client RPC intervals must overlap for at least 95% of both the measured interval and the span from restart launch through the final sample. Each writer must acknowledge at least one upload during the measured interval.

The fixed cap of 14 distinct payloads per writer allows at most 7 MiB of foreground payload at each healthy-group owner, alongside 3 MiB of backlog payload per affected-group owner. These use the existing 8 MiB payload, 256 object and 1,024 part limits per store. This arithmetic covers logical payload. The private tmpfs also holds indexes and process files.

## Read the result

- `completedDuringWindow` is the delta between authoritative committed repair completion samples. `completedBeforeWindow` includes progress before the first sample following readiness. `remainingAtWindowEnd` is the original 96 obligations minus total completions at the final sample.
- Foreground latency and outcomes are assigned to the interval containing RPC completion. Full RPC latency includes the deliberate frame pacing, even for uploads started before the window. The p99 is sensitive to individual observations in this short run. Track refusals and acknowledgements alongside repair progress.
- The final sample closes the window and tells both writers to finish their current request and stop. `windowEndToObservedDrainMs` covers the subsequent wait for an empty authoritative queue. The driver then checks exact bytes through clean EOF at all three assigned owners for every acknowledged write, including foreground tail completions. It requires 288 verified backlog copies.

The overlap count is measured at the client. It captures RPC lifetime and can include transport delays and brief gaps where the worker starts a repair. This experiment compares local contention and recovery. Persistent-volume costs, sustained production traffic and independent failure domains remain [production gates](PRODUCTION.md#evidence-required-before-release).

## Six paired trials

The same driver at `47ea17a` ran against `8492a63` and the service at
`3cdcc49`. Both were release builds with rustc 1.101.0 targeting
aarch64-unknown-linux-musl. Linux 7.3.9 ARM64 VM, four virtual CPUs,
4 GiB RAM, tmpfs on a shared development host. Host contention was
uncontrolled. All trials had workload fingerprint
`f9f2cc023be07b5040c6ec01d19d760e1085d5bc70af8fff4fcbb9c33dfe9007`.
The baseline ran first in odd pairs and second in even pairs.

| Measurement, median (min–max) | Baseline | One-buffer admission |
| --- | ---: | ---: |
| Repairs completed during uploads, out of 96 | 0.5 (0–1) | 96 (96–96) |
| Obligations remaining at the end of the window | 95.5 (95–96) | 0 (0–0) |
| Acknowledged foreground writes during the window | 14 (14–14) | 14 (14–14) |
| Foreground p99, ms | 900.5 (894.3–902.5) | 905.0 (895.4–910.2) |
| Time from window end to observed empty queue, ms | 3,195.0 (3,027.1–3,210.0) | 14.6 (14.3–15.5) |

All 12 trials began the window with zero completed repairs. No in-window
upload was refused. Each trial verified 288 backlog copies and 48 foreground
copies, including uploads completed after the window. The median paired
increase in foreground p99 was 4.6 ms. With only 14 samples per window,
p99 was the maximum and includes 840 ms of scheduled frame spacing.
The candidate's final queue check includes sampling overhead even when
the queue was already empty.

The separate `recovery_transfers` test held two uploads continuously.
The baseline missed the 18-second repair deadline. The candidate passed
three repetitions, including deferral while three slots were occupied.
The workload measures recovery of a fixed backlog during uploads to a
healthy group. It does not measure a growing backlog or physical writes.

## Verification mode under load

Use the same release service for both runs. Alternate `--pressure` and
`--pressure-local` within successive pairs. The second mode enables
`FORGE_LOCAL_VERIFY=1` on every owner, including the returning process,
and on the authority. Keep the edges unchanged. Use the
[paired summary](PRESSURE_SUMMARY.md) to check the logs.

Six alternating ARM64 Linux tmpfs pairs completed 96 repairs and
acknowledged 14 foreground writes per measured interval in both modes,
without refusals. Median foreground p99 was 901.6 ms streamed
(876.0–906.1) and 908.9 ms local (892.7–912.3). The median paired
increase was 7.0 ms. Each upload includes 840 ms of deliberate pacing.
This small sample cannot resolve production tail latency. See the
[separate idle measurement](REPAIR_COST.md) for traffic and CPU costs.
