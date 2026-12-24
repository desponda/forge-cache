# Router memory under verified reads and action closure checks

Compare two compatible Linux release binaries with the same loopback owners,
placement, requests, and verified data. Build the baseline and candidate
from their respective revisions. Choose the verified-range implementation
immediately before the streaming change so both binaries support the same
warm range protocol. The baseline binary serves the three owner stores for
both variants.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --example router-memory
bench=native/service/target/release/examples/router-memory
"$bench" "$BASELINE" "$CANDIDATE" --quick
"$bench" "$BASELINE" "$CANDIDATE" --pairs=6 > router-memory.jsonl
```

The regular profile uses four distinct 16 MiB objects and four independent
client channels. The quick profile uses two 4 MiB objects and two channels.
Defaults are three pairs for the regular profile and one pair for quick.
Pass the same binary twice for a harness smoke test.
The fixture alternates baseline and candidate order on successive pairs.
Owner and router settings start from a clean environment and use default
strict replication. Owners use fresh processes for each trial and one
disposable set of stores seeded once through their normal ByteStream API.
Seeding reads back every byte directly from all three owners before timing.
Allow space for at least 192 MiB of payload plus indexes and filesystem
headroom in the regular profile. Set `TMPDIR` to the filesystem under test.

## Phases

Each phase starts a new measured router. Separate processes prevent an earlier
phase from raising the measured router's lifetime memory high-water mark.

| Phase | Untimed setup | Timed work per client |
| --- | --- | --- |
| Cold slice | Open a new router and connect clients | One 4 KiB read of a distinct object |
| Warm slice | Read and verify one 4 KiB slice per key through that router | Eight reads of the same slice, or two in quick mode |
| Action publish | Open a fresh action database | Publish one action referring to that client's large object |
| Action lookup | Persist the actions with a baseline router and restart on its action database | Fetch one action with a large output dependency |

Cold requests target distinct keys in a fresh proof cache. The fixture uses
distinct router proof slots so the warm primers remain resident. Every slice
lies within one 64 KiB proof block. The client compares each response with the
corresponding original bytes and requires a successful end of stream. Action
responses must match the complete fixture result. After publication timing
ends, the fixture looks up the published actions to verify that they are
available.

The cold-read candidate is expected to authenticate the complete replica
response before returning the slice, while retaining only the requested bytes
and block proofs. The warm control still uses the existing proof-backed
range path. Action closure checks authenticate dependency payloads through
successful owner completion. The candidate can discard those bytes as they
are verified. This benchmark measures the resulting process memory and
latency. Fault-injection tests cover invalid data, truncation, and trailers.

## Interpreting the report

The JSONL workload record identifies both binaries by SHA-256 and includes a
workload fingerprint, profile, and host metadata. Record both Git revisions,
the release build settings, storage medium, and any host contention alongside
the raw rows.

- Each trial reports exact-verification results, operation counts, error
  codes and messages, wall time, throughput, and nearest-rank p50, p95, and
  p99 over attempted RPCs. The few calls per phase give limited percentile
  resolution. Compare paired wall times and the distribution across repeats.
- Linux reports router, owner, and client RSS at both boundaries and at a
  target 10 ms interval during measurement. The total peak uses the largest
  sum observed in one sample. Processes are sampled sequentially and shared
  pages count once per process.
- Process-lifetime `VmHWM` is recorded both before and after the timed window.
  Compare the router's sampled peak, rise from pre-phase RSS, and HWM
  increase together. Especially for the warmed control, priming contributes
  to the *before* HWM. A zero HWM increase means the phase stayed below that
  earlier high-water mark.
- Successful pairs include signed candidate-minus-baseline measurements.
  Invalid results produce failed rows and a nonzero exit. Startup, seeding,
  prime, and persistence checks fall outside the reported timings. Trials
  have a 90-second bound and child supervision also handles interruption.

These are process RSS and local client timing measurements. They do not
measure owner wire bytes, per-allocation peak size, physical disk I/O, or
cross-host scaling. The quick profile is a correctness smoke check.

## Initial paired results

Six regular pairs ran with Rust 1.101.0 release binaries, Linux 7.3.9 ARM64, four virtual CPUs, 4 GiB and tmpfs. The baseline was `112b6b2`. All 48 phase trials passed. Executable hashes in baseline and candidate order were `f827cfa431f6b7b9f53c16aa8493b5c6351dd8ad5715addaddf3419251396f38` and `33e9e9e15981b517f94b16c586b44d0bae1f73faa189d27b82f4dd026d2a61f4`. Each cell shows medians across trials, baseline then candidate.

| Phase | Router VmHWM after (KiB) | Router sampled peak RSS (KiB) | RPC p95 (ms) |
| --- | ---: | ---: | ---: |
| Cold slice | 66578 / 12614 | 65652 / 12722 | 196.665 / 192.530 |
| Warm slice | 24280 / 9570 | 7284 / 7256 | 65.332 / 67.325 |
| Action publish | 74938 / 12926 | 74220 / 12434 | 404.360 / 398.536 |
| Action lookup | 51284 / 12828 | 47474 / 11884 | 105.414 / 102.795 |

Router memory fell most for publication and cold slices. Warm sampled residency was nearly unchanged, and warm p95 increased about 3%. Priming explains why the warm phase includes work outside the sampled peak in its lifetime high water. Recheck tails under longer mixed traffic. These four-client phases have too few observations for a tail guarantee.
