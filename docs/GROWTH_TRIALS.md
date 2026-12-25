# Paired live-growth receipts

`growth-trials` compares six existing [persistent guest expansion](GUEST_EXPANSION.md)
captures offline. It reads one capture directory for each unpaced and
paced run in three adjacent matched pairs. Keep the capture tree read-only.

```sh
CARGO_BUILD_JOBS=1 cargo run --offline --locked --release \
  --manifest-path native/service/Cargo.toml --example growth-trials -- "$CAPTURE_ROOT"
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --example growth-trials
```

The root contains `trials.log` and `{u1,p1,u2,p2,u3,p3}{exp,re,au}/`.
Each phase directory contains `host.log` and exactly the seven node logs
`node1.log` through `node7.log`. The schedule records a service binary
fingerprint and all three phase completions for each trial. The reader
checks that the two variants have distinct fingerprints, each variant
keeps one fingerprint, and the two sides of each pair ran consecutively.
Full measurements come from the node logs. The runner's truncated JSON
console progress is ignored.

Each guest must report its expected node slot, phase listener and clean
exit. Boot IDs must differ across all guests, phases and trials, and each
process delta must match its guest boot. The reader checks the initial
and committed owner roster, the ordered growth marks, acknowledged
foreground volumes, routed verification before and after restart, and
both direct-audit ranges on all six owners. It independently hashes the
guest corpus and applies the reference weighted placement to recompute
exact hit and miss counts. Every pair must have the same corpus and
foreground volumes. Supported seed and foreground-write object counts are
512 and 64, or 2,048 and 512, with 128 KiB objects in both cases.

The JSON report gives each run in capture order, paced-minus-unpaced
timing changes, foreground and reopen p99 maxima, and guest block and
process writes by phase and role. Slower or more expensive complete runs
remain in the comparison. A failed or incomplete capture exits with a
diagnostic and emits no comparative ratios. The reader preserves supplied
bridge drop and retry counters. Unknown flush data remains unknown.

## Saved three-pair replay

Each measured run seeded 512 objects, verified 128 foreground objects,
acknowledged and read back 64 foreground writes, then added 64 objects
after cutover. Routed verify and reopen each checked all 640 objects.
Direct owner audits reported 2,832 verified copies and 1,008 expected
absences per trial. All guests exited cleanly. All 18 phase logs recorded
zero host bridge drops and retries.

| Pair | Unpaced publication | Paced publication | Change | Foreground read p99 change | Foreground write p99 change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 14.89 s | 13.02 s | −1.87 s | −0.23 ms | +38.86 ms |
| 2 | 15.77 s | 13.32 s | −2.45 s | +10.57 ms | −0.45 ms |
| 3 | 15.96 s | 13.83 s | −2.13 s | +5.76 ms | +18.70 ms |

The median paired publication time ratio was 0.867. The largest observed
foreground read p99 was 29.53 ms unpaced and 40.10 ms paced. The largest
write p99 was 229.64 ms unpaced and 236.27 ms paced. Those write tails are
the highest observed samples from four RPCs per run. Expansion owner
block writes ranged from 437,501,952 to 437,686,272 bytes unpaced, and
437,592,064 to 437,760,000 bytes paced. Process writes ranged from
413,945,856 to 414,056,448 bytes unpaced, and 414,027,776 to
414,044,160 bytes paced.

The marks bracket the runner's copy witness and foreground checkpoint.
They cannot identify which individual writes overlapped a copy RPC. The
capture runner supplies trial order, build provenance and interval
boundaries. The verifier checks their internal consistency. It does not
authenticate logs or recover the returned payload bytes from them.
Guest block and process counters have distinct scopes and do not measure
physical media writes. The run shared a single physical host and leaves
the [production gates](PRODUCTION.md#evidence-required-before-release) open.
