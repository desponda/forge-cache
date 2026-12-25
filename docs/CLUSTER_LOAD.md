# Local cluster load experiments

Use a Linux host with the locked Cargo dependencies cached. The Rust drivers start local processes on loopback with disposable stores. Record the service revision, client driver, filesystem and build mode with every run.

## Hot mirror read comparison

Check whether the deadline hint for a stopped member adds overhead to ordinary read rotation. Build each revision in a separate checkout and target directory, then point `prior` and `candidate` at the release executables. From the newer checkout run the following.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example replica-reads
driver=native/service/target/release/examples/replica-reads
for pair in 1 2 3 4 5 6 7 8 9 10; do
  if [ "$((pair % 2))" = 1 ]; then
    set -- "$prior" "$candidate"
  else
    set -- "$candidate" "$prior"
  fi
  for service in "$@"; do
    printf 'pair %s %s\n' "$pair" "$service" >&2
    "$driver" mirror "$service" || exit 1
  done
done > mirror-pairs.jsonl
```

Each invocation of `mirror` measures one hot 64 KiB object with one or four request lanes, first with three owners and then with one stopped. Each case has 24 warmup reads and 384 measured reads. The Rust lanes use a shared Tonic channel. Use the median of the ten per-run p95 values in milliseconds and the median of the ten successful read rates. The driver writes one JSON row per invocation with four cases. Check measured errors, warmup errors and owner hit deltas within each case. Keep failures in the report and compare each pair with the same driver.

The historical comparison used the Node driver and `2e2dd3d` and `3a680b7` release builds on ARM64 Linux with four virtual CPUs, 4 GiB RAM and memory-backed storage. Three pairs ran in the first VM boot and seven in the second. Pair order alternated throughout. All 30,720 measured reads succeeded.

| Responding owners | Clients | Prior p95 ms | Candidate p95 ms | Prior reads/s | Candidate reads/s |
| --- | --- | --- | --- | --- | --- |
| 3 | 1 | 0.706 | 0.719 | 1,740 | 1,725 |
| 3 | 4 | 2.540 | 2.696 | 3,643 | 3,665 |
| 2 | 1 | 0.604 | 0.597 | 1,954 | 1,943 |
| 2 | 4 | 2.188 | 1.728 | 4,009 | 4,016 |

The healthy four-client p95 increased by about 6%. In the first three pairs it rose from 2.728 to 3.169 ms. Extending to ten pairs reduced the measured difference. The stopped-owner four-client p95 fell, while median throughput in each case changed by less than 1%. These short trials do not establish a general speedup. Recheck with longer steady traffic on independent storage devices. A stopped owner here has exited. The [suspension fixture](VERIFICATION.md#stalled-owner) separately tests a connected owner that stops responding.

## Growth and recovery under traffic

The remaining experiments used the same ARM64 Linux VM configuration with a release build of `5852c68`, whose tree matched `3a680b7`. Each uses a separate disposable cluster. Treat the single runs as smoke evidence.

- [Foreground reads during prefill](PREFILL_IMPACT.md) completed 7,669 requests before prefill and 7,630 during it with zero errors in two-second windows. The four lanes measured 3,834 and 3,816 reads/s respectively. The migration ran at a configured 2 MiB/s logical rate. The fixture verified 520 payloads after cutover. Repeat with independent storage devices and higher transfer rates before choosing a production limit.
- [Repair lag](REPAIR_LOAD.md) tracked 152 writes acknowledged within a four-second window. Including survivor checks, the interval from confirmed process exit to restart request was 4,005 ms. Direct observation first found none of those copies missing about 3.45 seconds after the restart request. The final check verified all 330 acknowledged objects on each of three owners. The probe interval limits the timing precision.

## Single-owner frontend memory

The historical Node RAM driver ran six alternating pairs of the v1 workload with a 1 MiB resident budget in the enabled arm. Each phase below measures 128 reads. Rates and p95 values are medians of six runs per configuration. [RAM workload and active commands](RAM_LOAD.md)

| Phase | Owner calls off / on | Reads/s off / on | p95 ms off / on |
| --- | --- | --- | --- |
| Repeated hot key | 128 / 0 | 1,442 / 2,294 | 5.21 / 4.13 |
| Distinct hot keys | 128 / 0 | 1,384 / 2,375 | 5.22 / 4.18 |
| Distinct cold keys | 128 / 128 | 1,197 / 939 | 5.70 / 6.71 |

With caching enabled the cold scan displaced the full hot set. All four post-scan probes went to the owner in both configurations. The highest sampled frontend RSS was 5,972 KiB disabled and 7,288 KiB enabled. Sampling can miss peaks. The cold-read regression and displaced hot keys motivate testing a second-hit admission policy before changing defaults.
