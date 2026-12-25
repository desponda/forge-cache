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
