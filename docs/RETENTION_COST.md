# Retention cost under CDC churn

`retention-cost-v1` runs one binary per process. Build the **same example source** against each revision. Use separate clean checkouts and target directories. If the baseline predates the example, copy only `native/service/examples/retention-cost/main.rs` into its corresponding example directory before building.

```sh
CARGO_BUILD_JOBS=1 cargo build --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example retention-cost
TMPDIR=/dev/shm timeout 48s native/service/target/release/examples/retention-cost \
  "$(git rev-parse HEAD)" > retention-cost.json
```

Build outside the timed run. Run the two binaries separately on the same quiet four-CPU Linux host and filesystem. Use a tmpfs with at least 2 GiB capacity for the reference experiment. Alternate revision order across pairs and retain raw reports. Every invocation uses fresh stores and emits one JSON record after all checks pass. Keep output files outside the temporary stores.

```sh
native/service/target/release/examples/retention-cost compare baseline.json candidate.json
```

The comparison checks workload and outcome parity before reporting a candidate-to-baseline elapsed ratio per profile. The input reports also contain CPU, latency and I/O results.

## Workload

Each policy and API combination has its own store. The policies are FIFO and second chance. The APIs are single `RetainingStore::put` and grouped `RetainingStore::put_batch`. The four profiles each start with 12 objects and a byte quota equal to their distinct CDC payload. The audited retaining store handles 96 write turns. Every turn reads one of three fixed hot keys. Single writes submit one fresh object. The grouped call submits a fresh object, a hot key and a second fresh object in that order. Success counts include duplicate puts, and a refusal is specific to that item. Compare revisions **within** each API and policy.

Objects reuse a deterministic 384 KiB prefix, with a one-byte insertion before it for one quarter of IDs. A distinct pseudorandom tail ranges from 48 to 96 KiB. The report includes shared CDC bytes observed between a plain and a shifted object. The separate joined-gap preflight requires a 14 KiB replacement to span an 8 KiB hole and the neighboring 8 KiB victim. It runs through each API and policy before timing. Sustained outcomes separately report tail and gap replacements, including candidates, inspections and popularity rotations.

After each timed replay, reopen the store and rerun its audit. Check every fixture object for exact bytes when present, reject any unacknowledged resident, reconcile resident counts with inventory, and require the final turn's successful keys to survive. The trace fingerprint binds observed hot hits, per-item admissions/refusals and reopened resident IDs. Compare workload version, shared chunk bytes, quota and the complete `outcomes` object across matched profiles before interpreting timings. Keep behavior changes visible and investigate differing outcomes before attributing gains to CPU savings.

## Measurements

The timed interval includes writer calls, hot probes and trace bookkeeping. It excludes generation, initial population, preflight, reopening and audit. Each profile reports elapsed nanoseconds, per-call p50/p95/p99 write latency, process user and system CPU ticks from `/proc/self/stat`, and `/proc/self/io` deltas. CPU ticks use the host's `CLK_TCK` and can be coarse for short runs. Process counters include bookkeeping and the counter sampling reads. File deltas cover apparent and allocated index and payload bytes, indexed payload, committed extent and unpublished tail. They are net changes, so reuse and overwrites can leave them at zero. Process I/O and tmpfs allocation do not measure device writes.

Use paired elapsed and CPU changes with all committed counts intact. Report variance, especially when a profile fits only a few CPU ticks. The deadline checks between synchronous operations and the external 48-second process limit bound the reference run. This synthetic fixture covers audited single-process storage and provides no persistent-device or multi-client latency measurement.

## Five paired refill trials

The baseline was `71753fd`. The refill executable reported
`4faa97bd73c1467316aa19fe55ccd17b00b0f392+dirty.586a38718b9c`.
The archived refill sources match the release paths in `115f298` for the
changed storage modules. The differences are test-only counters and test
code. The results are from the archived executable. A clean build at
`115f298` is the reproducible candidate for a follow-up.

Each pair ran sequentially in an ARM64 Linux 7.3.9 VM with four virtual
CPUs and an initially empty 2 GiB tmpfs. The baseline ran first in odd
pairs and second in even pairs. All five VM runs exited successfully.
Every run used the same workload and four profiles in the same order.

After building both examples as above, set `baseline` and `refill` to
the absolute paths to the matching release executables and set `TMPDIR`
to a private directory on the test tmpfs. Run from a fresh directory
outside the temporary stores.

```sh
(
  set -eu
  : "${TMPDIR:?set TMPDIR to a private directory on the test tmpfs}"
  export TMPDIR
  for pair in 1 2 3 4 5; do
    base_log="pair-$pair-baseline.json"
    refill_log="pair-$pair-refill.json"
    if [ "$((pair % 2))" -eq 1 ]; then
      timeout 48s "$baseline" 71753fd > "$base_log"
      timeout 48s "$refill" 115f298 > "$refill_log"
    else
      timeout 48s "$refill" 115f298 > "$refill_log"
      timeout 48s "$baseline" 71753fd > "$base_log"
    fi
    "$refill" compare "$base_log" "$refill_log" > "pair-$pair-compare.json"
  done
)
```

Values show baseline → refill. CPU is the sum of user and system ticks.

| Policy | API | Pair | Elapsed (ms) | CPU (ticks) | Write p95 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| FIFO | put | 1 | 1470.24 → 1047.51 | 147 → 106 | 21.09 → 12.17 |
| FIFO | put | 2 | 2215.76 → 1052.16 | 222 → 105 | 46.24 → 12.17 |
| FIFO | put | 3 | 1068.11 → 1341.32 | 107 → 133 | 12.93 → 20.51 |
| FIFO | put | 4 | 1189.85 → 1050.62 | 119 → 105 | 14.15 → 12.43 |
| FIFO | put | 5 | 1054.02 → 1034.37 | 106 → 104 | 12.88 → 11.96 |
| FIFO | put_batch | 1 | 1986.23 → 1573.67 | 199 → 158 | 24.77 → 17.98 |
| FIFO | put_batch | 2 | 1921.99 → 1579.91 | 193 → 158 | 23.82 → 18.31 |
| FIFO | put_batch | 3 | 1674.07 → 2898.35 | 168 → 291 | 21.10 → 56.75 |
| FIFO | put_batch | 4 | 1569.13 → 1653.11 | 157 → 165 | 17.82 → 20.19 |
| FIFO | put_batch | 5 | 1588.23 → 1589.58 | 158 → 159 | 18.09 → 20.20 |
| Second chance | put | 1 | 1190.69 → 1029.19 | 118 → 103 | 15.02 → 11.00 |
| Second chance | put | 2 | 1072.64 → 1676.16 | 107 → 167 | 12.23 → 35.53 |
| Second chance | put | 3 | 1066.84 → 1994.07 | 107 → 200 | 12.25 → 47.78 |
| Second chance | put | 4 | 1056.02 → 1027.12 | 105 → 103 | 12.15 → 10.96 |
| Second chance | put | 5 | 1034.76 → 1055.96 | 103 → 106 | 10.83 → 12.58 |
| Second chance | put_batch | 1 | 1701.74 → 1698.62 | 170 → 170 | 19.38 → 18.95 |
| Second chance | put_batch | 2 | 1672.60 → 2607.90 | 167 → 261 | 17.75 → 46.03 |
| Second chance | put_batch | 3 | 2419.10 → 1888.46 | 242 → 189 | 39.84 → 22.53 |
| Second chance | put_batch | 4 | 1663.89 → 1793.45 | 166 → 180 | 17.48 → 23.95 |
| Second chance | put_batch | 5 | 1658.72 → 1677.80 | 166 → 168 | 17.05 → 19.34 |

Each cell below is the median and full range of the five paired percentage
changes, calculated as 100 × (refill / baseline − 1).

| Policy | API | Elapsed % [min, max] | CPU % [min, max] | Write p95 % [min, max] |
| --- | --- | ---: | ---: | ---: |
| FIFO | put | −11.7 [−52.5, +25.6] | −11.8 [−52.7, +24.3] | −12.2 [−73.7, +58.6] |
| FIFO | put_batch | +0.1 [−20.8, +73.1] | +0.6 [−20.6, +73.2] | +11.6 [−27.4, +169.0] |
| Second chance | put | +2.0 [−13.6, +86.9] | +2.9 [−12.7, +86.9] | +16.2 [−26.8, +290.0] |
| Second chance | put_batch | +1.2 [−21.9, +55.9] | +1.2 [−21.9, +56.3] | +13.4 [−43.4, +159.4] |

### Admission and integrity

The complete outcomes, trace fingerprints, reopened audits and residents,
and net storage deltas matched in every pair. These counts held for every
replay of each profile.

| Policy | API | Accepted / full | Candidates / inspections / rotations | Tail / gap replacements | Hot hits |
| --- | --- | ---: | ---: | ---: | ---: |
| FIFO | put | 25 / 71 | 355 / 355 / 0 | 15 / 10 | 35 |
| FIFO | put_batch | 59 / 229 | 334 / 360 / 0 | 14 / 10 | 35 |
| Second chance | put | 23 / 73 | 324 / 386 / 62 | 14 / 9 | 75 |
| Second chance | put_batch | 113 / 175 | 339 / 452 / 90 | 9 / 8 | 96 |

The test-only admission counters at `115f298` assert the input work
separately from this timing run. For a three-block, 768 KiB input,
the initial append examines one 256 KiB chunk before hitting capacity.
Replacement demand then scans the full input. Both the successful refill
and the refusal must total 1 MiB of yielded CDC chunk bytes and 1 MiB of
chunk-hash input, for both singleton and batch entry points. Whole-object
hash input is 768 KiB on refusal and 1.5 MiB on success. The successful
refill retains full object validation and rechecks retained chunks
against the post-eviction index. The tests also check exact bytes, the
victim outcome, and a store audit.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --lib refill_work::
```

Each replacement attempt examines at most four candidates. The 4 MiB
input cap and 16 KiB minimum non-final CDC chunk bound the temporary list
to 256 hash-and-slice descriptors. The refill borrows input bytes. These
are per-attempt bounds. The timing fixture has no peak scratch memory
measurement under concurrent load.

### Interpretation and follow-up

Second chance batch p95 rose in three of five pairs. The median paired
increase was 2.29 ms, with individual changes from −17.30 to +28.29 ms.
FIFO batch, the closest control, also rose by a median 2.10 ms. Pair 2
slowed both candidate second chance profiles. In pair 3 the baseline
second chance batch and the candidate FIFO batch had their highest p95s.
CPU ticks generally moved with elapsed time. The logs lack scheduler and
host contention measurements, so the outliers cannot be assigned to VM
contention or a storage stage. With 96 calls per profile, p95 is the
fifth-slowest call. The logs do not retain its turn or admission path.

Repeat at least 12 alternating pairs from clean builds, with
baseline-versus-baseline control pairs and balanced profile order.
Record per-turn wall time, thread CPU, scheduler wait, admission outcome,
and time in demand scans, victim checks, retained-byte verification and
index commits. Retain the reopen and outcome checks and measure peak
scratch allocation. The current evidence establishes replay parity and a
bounded input-work change. A policy-specific regression, sustained
latency under concurrent load, and physical device cost remain open.
