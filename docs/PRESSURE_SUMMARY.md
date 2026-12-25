# Compare repair pressure trials

Run both variants on the same ARM64 Linux host and private tmpfs. Use
the same release driver within each comparison. Record the service and
driver revisions, Rust version, and host setup. See [the workload
guide](REJOIN_PRESSURE.md) for the traffic schedule and storage limits.

## Build the Rust tools

From the checkout containing this guide, build the summary and the
original binary comparison driver. The original driver at `71753fd`
emits workload records without `localVerify`.

```sh
export CARGO_BUILD_JOBS=1
manifest=native/service/Cargo.toml
cargo build --offline --locked --release --manifest-path "$manifest" \
  --example pressure-summary --example rejoin-load
summary="$PWD/native/service/target/release/examples/pressure-summary"
binary_driver="$PWD/native/service/target/release/examples/rejoin-load"
```

For the original comparison, build `forge-service` at `8492a63` and
`3cdcc49` in separate checkouts. For the owner local verification
comparison, build `forge-service` at `a81b563` and build the driver from
the companion checkout that supports `--pressure-local`. Run these
commands from the corresponding checkout roots.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example rejoin-load
```

## Collect six pairs per comparison

Set `baseline` and `candidate` to the absolute paths to the two original
service binaries, `local_service` to the absolute path to the `a81b563`
binary, and `local_driver` to the companion driver's executable. Set
`TMPDIR` to a private directory on the trial tmpfs before collecting
any runs. Run the following in a fresh directory for the logs.

```sh
run_pairs() (
  set -eu
  driver=$1
  service_a=$2
  flag_a=$3
  service_b=$4
  flag_b=$5
  prefix=$6
  for pair in 1 2 3 4 5 6; do
    if [ "$pair" -le 3 ]; then
      log="$prefix-1.log"
    else
      log="$prefix-2.log"
    fi
    if [ "$((pair % 2))" -eq 1 ]; then
      "$driver" "$service_a" "$flag_a" >> "$log"
      "$driver" "$service_b" "$flag_b" >> "$log"
    else
      "$driver" "$service_b" "$flag_b" >> "$log"
      "$driver" "$service_a" "$flag_a" >> "$log"
    fi
  done
)

run_pairs "$binary_driver" "$baseline" --pressure "$candidate" --pressure binary &&
  "$summary" binary-1.log binary-2.log > binary-summary.json

run_pairs "$local_driver" "$local_service" --pressure "$local_service" --pressure-local local &&
  "$summary" local-1.log local-2.log > local-summary.json
```

Each file contains three adjacent pairs in execution order. The first file
starts with A then B, and the second starts with B then A. The binary
comparison requires two distinct binary fingerprints and omitted
`localVerify` fields. The local comparison keeps a single binary
fingerprint and alternates `localVerify: false` and `localVerify: true`.
The companion driver writes the flag in both modes.

## Read the JSON summary

- `completedBeforeWindow` counts repairs committed before the opening
  sample. `completedDuringWindow` is the difference between the closing
  and opening samples. Both counts plus `remainingAtWindowEnd` must equal
  96. `windowEndToObservedDrainMs` includes the subsequent wait to observe
  an empty queue, including polling overhead when the queue is already empty.
- `acknowledged`, `refused`, and `foregroundOutcomes` cover RPCs that
  complete during the window. Outcomes are totals across six trials per
  variant. The per-trial p99 uses full RPC latency, including frame pacing.
  `allP99Ms` includes refusals, and `acknowledgedP99Ms` covers successful
  calls. With at most 28 samples in a trial, each nearest-rank p99 is its
  population's maximum. The all-attempt p99 must therefore be at least
  as large as the acknowledged p99. Each reported median and range
  summarizes six per-trial p99s.
- Both overlap fields measure concurrent client RPC lifetimes. One covers
  the sampled window and the other runs from the start of the owner
  restart through the closing sample. Final copy counts cover every
  acknowledged write, including completions outside the sampled window.
- `pairedDeltasSecondMinusFirst` gives six B minus A differences in pair
  order, followed by their median and range. A positive completion delta
  means B repaired more during the window. A positive latency delta
  means B took longer at p99.

The summary exits unsuccessfully on malformed JSON records, missing or
reordered trial records, mismatched workload fingerprints or host metadata,
invalid admission counts, timing, overlap or debt arithmetic, or a final
record without an empty queue and three verified copies per acknowledged
object. Foreground outcome names must be `Ok`, `ResourceExhausted`,
`Unavailable`, or `DeadlineExceeded`. An explicit `FORGE_VM_EXIT=`
marker must show status zero. Other non-JSON harness lines are ignored,
so keep the driver exit status when collecting logs. If a driver
invocation fails, preserve the failed logs and start a fresh comparison
directory to retain the original pair order and all attempts.
