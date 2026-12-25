# Shared replica preparation load

`replica-load` compares sequential ordinary writes to three fresh stores
with `Store::put_replicas` on the same release build. Use a Linux host with
procfs and an isolated filesystem under `TMPDIR`. Run from the repository
root with the locked Rust dependencies cached.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example replica-load
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --example replica-load
bench=native/service/target/release/examples/replica-load
"$bench" --quick
"$bench" > replica-load.jsonl
```

The default runs five pairs per workload, reversing method order in even
pairs. Quick mode uses a smaller corpus and one pair. Override the count
with `--pairs=1..8`. The controller reaps its worker before removing its
private directories. The worker has a 56-second deadline, plus up to two
seconds for forced reaping. Only one trial's stores live at a time.

## Workloads

| Case | Regular timed writes | Quick timed writes | Setup |
| --- | --- | --- | --- |
| Unique small | 512 distinct 4 KiB blobs | 128 distinct 4 KiB blobs | Empty stores |
| Large CDC | Six 1 MiB blobs and two 4 MiB blobs | One 1 MiB blob and one 4 MiB blob | Empty stores |
| Shifted reuse | Six 1 MiB blobs with a 17-byte prefix inserted | Two such edits | Seed the unshifted originals in every store |

The input bytes, digests, and batch boundaries are identical within a pair.
Batches have at most 128 items and 3 MiB. A larger object uses a singleton
through the same API under its object limit. The ordinary control writes
each prepared batch to all three stores in order, checking each returned
item. It uses `put` for objects above 3 MiB and `put_batch` otherwise,
matching the ordinary growth path.
Shared trials call `put_replicas` once per batch. The timed interval includes
the API's validation, admission, payload and metadata writes, and syncs.
Fixture generation, pre-seeding, closing, reopening, and verification are
outside it.

Every trial reopens all three stores, compares each complete inventory, and
checks the exact original and added bytes through normal verified reads.
An independent set of fixture chunk digests and lengths predicts the segment
length and demonstrates substantial chunk reuse after a prefix edit.
This uses the production chunker to define boundaries and a separate model
to count distinct chunks. The segment-length comparison measures
bytes in the deduplicated payload file.

## Report

The workload row records a fixed seed, trace fingerprint, profile and
batch limits. Record the source revision, Rust version, release settings,
host, filesystem, and any competing work alongside it. Compare the median
and range of per-trial results by case and method, retaining all rows.

- Logical throughput counts input bytes once. The report also gives the
  logical bytes across all three replicas.
- Wall time comes from the monotonic clock. CPU time is the Linux
  `/proc/thread-self/schedstat` running-time delta for the synchronous
  worker. It excludes blocked time and includes the sampling overhead.
- `newSegmentBytesPerStore` counts additional file length. It does not
  measure device traffic, metadata writes, or write amplification.
- A write, inventory, or byte mismatch fails the invocation. Crash recovery
  and partial-copy retry behavior belong to fault tests. This fixture
  measures healthy sequential writes on one host.

## End-to-end growth

Compare the release service from `2f75342` against `800afcb` using the
[paired growth workload](GROWTH_ACTIONS.md) with the baseline first,
then `--compare` and the candidate binary. Run once with `--full` and
once with `--wide`. Linux 7.3.9 ARM64, four virtual CPUs, 4 GiB RAM,
tmpfs. Both versions already reuse the final destination scan.

| Profile and references | Trials per version | Baseline median ms | Shared preparation median ms |
| --- | ---: | ---: | ---: |
| Full disjoint | 5 | 1,318 | 950 |
| Full shared | 5 | 1,313 | 952 |
| Wide disjoint | 2 | 631 | 519 |
| Wide shared | 2 | 621 | 481 |

All 28 trials verified every moved copy and action. Full disjoint includes
slow runs of 2,453 and 1,691 ms respectively. Other builds ran on the host.
Median sampled process high-water marks were within 100 KiB between
versions in every row. Reported character counts were identical within
each profile across versions. Full read and write counts were 279,436,601
and 216,555,438 bytes. This is a CPU optimization with no demonstrated
device write savings. Measure persistent disks and live prefill under
foreground load separately.

## Isolated store comparison

On the same ARM64 VM, release build `a1b0de9`, rustc 1.101.0,
aarch64-unknown-linux-musl, five default alternating pairs per case.
Trace `069bb9cdd55fa8404533504c049f8584d1714a938c9bb6c07a860a3c39379f3f`.
Median and range of logical MiB/s and worker CPU milliseconds per trial,
rounded. CPU samples were coarse for the small case. The worker
verified all three stores after every trial.

| Case | Ordinary MiB/s | Shared MiB/s | Ordinary CPU ms | Shared CPU ms |
| --- | ---: | ---: | ---: | ---: |
| Unique small | 137.6 (128–138.3) | 250.3 (238–256.9) | 15 (14–15) | 8 (8–9) |
| Large CDC | 89.4 (88.4–89.7) | 252 (249.5–253.6) | 157 (156–159) | 55 (55–56) |
| Shifted reuse | 58.9 (58.8–59) | 104.3 (104.1–105.1) | 102 (101–102) | 57 (57–58) |
