# Owner-local action validation load

For `quorum-router` and `quorum-pool`, see the [shared catalog](#shared-catalog) trial below.

`verify-load-v1` compares streamed action dependency checks with `FORGE_LOCAL_VERIFY=1` using the same release service executable. Each trial creates three fresh standard owners and a fresh cluster authority on IPv4 loopback. Both modes use strict three-ack publication. The opt-in is applied to the owners and authority. The baseline leaves it unset. Use a service revision that implements the opt-in on both roles. The report records the binary SHA-256 and requested mode.

## Reproduce

Run from the repository root on Linux with `/proc` and pinned Rust dependencies cached. Set `TMPDIR` to select the trial filesystem. Allow at least 48 MiB for seeded replica payloads plus indexes and process overhead.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example verify-load
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --bin forge-service --example verify-load
native/service/target/release/examples/verify-load native/service/target/release/forge-service > /tmp/verify-load.jsonl
```

The default runs five alternating pairs with 16 measured publications and 16 measured lookups per trial. `--quick` runs one pair with four of each. One client issues one request at a time. The driver uses an eight-second RPC deadline, 40 seconds per trial and 240 seconds per run. Record the source revision, dirty state, toolchain, filesystem, and workload version when comparing results.

## Fixture

The parent seeds the same two 8 MiB deterministic SHA-256 objects into every owner before startup. Every distinct action points its executable output file and stdout at one object and its stderr at the other. This yields three references and two distinct dependencies per action. In a healthy streamed trial that entails 48 MiB of owner payload for successful publication across the triple and 16 MiB for a successful lookup. Actual process or interface counters include protocol and store overhead.

The client warms one separately keyed action, publishes the fixed workload, then looks up every action. Both RPCs must return the exact action result, including output digests, paths, flags and exit code. After measurement a missing-output publication must fail with `FAILED_PRECONDITION`, and the attempted action key must remain absent. After reaping the processes, the driver checks both payloads byte for byte on every owner. The benchmark uses the existing public ActionCache RPCs and does not call the private verifier directly.

## Measurements

Each JSONL trial records publication and lookup counts, status-code errors, elapsed time, successful operation rates, and nearest-rank p50, p95 and p99 over verified calls. With 4 or 16 samples per phase, p99 is the maximum. Setup, warmup, the missing-output probe, shutdown and replica checks fall outside these timings. The warmup has a separate resource delta.

Before and after each phase the driver reads CPU ticks from `/proc/<pid>/stat`, I/O counters from `/proc/<pid>/io`, and RSS and lifetime high water from `/proc/<pid>/status` for the authority and each owner. CPU ticks are kernel `USER_HZ` units. RSS reports the endpoint snapshots. Lifetime high water is cumulative within the trial and can include startup or earlier phases. The driver records logical read and write syscall bytes and calls separately from kernel storage-byte accounting. These counters exclude the client process and cannot attribute device traffic.

`--isolated-loopback` optionally reports RX and TX bytes and packets from `/proc/net/dev`. Use it only in a dedicated network namespace or a private VM with no unrelated loopback traffic. The driver requires `lo` to be the only interface. If that check fails, procfs lacks the counters, or a phase delta cannot be calculated, the loopback field is `null`. Without the flag, it is always `null`. The counts include local protocol framing, acknowledgements and client traffic. Compare one direction across modes, since the same loopback packet can contribute to both RX and TX.

Use all measured pairs to report medians and ranges. A same-binary trial with the setting ignored cannot establish a comparison. This workload covers healthy strict publication and lookup with large repeated dependencies. Multi-host traffic, concurrent actions, degraded acknowledgements and persistent-storage behavior remain outside the profile.

## Local smoke evidence

The quick profile and eight unit tests passed in a private ARM64 Linux 7.3.9 VM on tmpfs. The smoke used release service revision `112b6b2b3f31e0cefe3b840fee2af2987c1ca741`, which predates owner-local verification. Both trials therefore exercised streaming. Each verified four publications, four lookups, the missing-output refusal and six owner copies. The loopback-only sampler reported about 202 MB RX for publication and 67.4 MB RX for lookup in each trial. This establishes fixture and counter behavior. A release binary with the owner and authority changes is required to measure the opt-in effect.

## Integrated paired trials

On ARM64 Linux 7.3.9, four vCPUs, tmpfs, Rust 1.101.0, run the default command with `--isolated-loopback`. The first integrated service build at `3fc2a3d`, before stricter receipt framing, ran over `9b8bce6` (release SHA-256 `b65edea34707aa3f453707a3992e885f3fd60aaabd88f6a954884506d9cb69c4`). All ten trials verified their actions, missing-output rejection and replica contents. Each cell shows median (minimum–maximum) across five trials per mode. RX and ticks cover 16 requests per phase.

| Phase | RX bytes | p50 ms | p95 ms | Authority ticks | Sum of owner ticks |
| --- | ---: | ---: | ---: | ---: | ---: |
| Publish streamed | 809558079 (809531870–809578488) | 171.31 (170.35–172.24) | 174.23 (172.93–176.42) | 157 (156–157) | 165 (162–166) |
| Publish local | 58502 (58306–58814) | 160.30 (159.58–161.20) | 170.29 (163.27–206.12) | 0 (0–0) | 257 (256–268) |
| Lookup streamed | 269881928 (269878548–269886010) | 57.37 (56.64–57.90) | 58.26 (57.09–73.89) | 52 (52–54) | 55 (53–58) |
| Lookup local | 24651 (24507–24755) | 53.46 (53.34–53.73) | 57.19 (55.17–60.75) | 0 (0–1) | 86 (84–88) |

The traffic reduction did not remove payload reads. Owner CPU increased by about 56% in each phase. Zero ticks reflects sampling resolution. Worst observed publication latency rose from 176.42 to 206.12 ms. Keep the mode opt-in and test saturated owners with unrelated reads before changing defaults.

## Large action lookup

Compare two ways of checking a file on the explicit large authority.
Use `verify-load-large-v2` to count bytes and `verify-load-large-direct-v1`
to measure elapsed time without a counting relay.
Run on an idle Linux guest with procfs, a disposable filesystem supporting
`O_TMPFILE` and read-only reopen via `/proc/self/fd`, and at least 1.25 GiB
free under `TMPDIR` for the full 128 MiB case. Keep Cargo build space
separate. Run one instance at a time with the same release binary in both
arms.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --bin forge-service --example verify-load
release=native/service/target/release
"$release/examples/verify-load" "$release/forge-service" \
  --large 16777253 --quick > verify-large-16m.jsonl
"$release/examples/verify-load" "$release/forge-service" \
  --large 134217728 > verify-large-128m.jsonl
"$release/examples/verify-load" "$release/forge-service" \
  --large 134217728 --no-tcp-proxy > verify-large-direct.jsonl
```

The baseline leaves `FORGE_LOCAL_VERIFY` unset. The paired arm sets it on
all three dedicated owners and the explicit large authority. Each arm
uses fresh volumes, three acknowledgements, one deterministic file and
one serial client. The default alternates arm order across two pairs
with three lookups per arm. `--quick` runs one pair and one lookup.
The client generates and hashes one frame at a time. The arm checks
the exact action result and downloaded digest, then opens all three
stopped owners strictly and verifies the file again. The whole arm is
bounded to 140 seconds, and the run to 600 seconds.

Each phase has its own interval for ByteStream upload, action update,
action lookup, and ByteStream download. In the counted workload, per-owner TCP relays set `TCP_NODELAY` on both
legs and count
bytes in both directions, including HTTP/2 and gRPC framing. They
exclude client traffic and TCP/IP-layer overhead. The lookup screen
requires one streamed file's bytes per completed baseline lookup and
only bounded control traffic in the opt-in arm. Publication still sends
the full file from every owner, and download still sends a complete
owner copy. Relays can affect latency. In the direct workload, the router connects
to the same owners in the same order without relays. Directional counts
are absent. Optional `--isolated-loopback` counters are available only
for the counted workload and include all loopback traffic. Use the flag
only when loopback is the sole interface. CPU, process I/O and RSS remain
separate. This test covers a healthy serial client on one host.

To test overlapping replica writes, append `--parallel-owners` to either
128 MiB command. This requests `FORGE_CLUSTER_PARALLEL=1` on the router
and records a separate workload version. The router can still fall back to
serial dispatch if its bounded wave is busy. All three acknowledgements
and all three strict reopens are still required.

### 128 MiB lookup and transfer results

The commands above passed at `64fee985` on ARM64 Linux 7.3.9, four
virtual CPUs and 4 GiB RAM, with stores and scratch on tmpfs. The
release service SHA-256 was
`f5f16357879f0e501581c0af3a2e6a85e68b85dba0643e5bd425ad47898aa865`.
The 16 MiB + 37 byte quick run checked fixture behavior. All four
128 MiB runs used the same file and service binary. Every arm verified
the download and all three owner copies after strict reopen.

Use the direct run for times and the counted run for traffic. The table
reports the median of two arms per setting, with serial replica writes.
The lookup row sums three lookups in each arm. Each other row has one
operation. Times are rounded to milliseconds. The upload row counts
traffic toward the owners. The other rows count traffic toward the router.

| Operation | Streamed, ms | At owner, ms | Streamed, TCP bytes | At owner, TCP bytes |
| --- | ---: | ---: | ---: | ---: |
| Upload | 1,251 | 1,228 | 403,017,681 | 403,017,740 |
| Publish action | 868 | 854 | 403,006,570 | 403,006,615 |
| Three lookups | 851 | 437 | 403,006,617 | 263 |
| Download | 485 | 485 | 134,339,972 | 134,338,941 |

Requesting parallel owner writes in a separate direct run reduced the
median upload to 698 ms with streamed checks and 681 ms with owner
checks. The matching counted run still sent about 403 MB to the owners
per upload. The direct lookup totals rose to 872 and 445 ms respectively.
These are separate runs with one client. They do not identify which waves
actually overlapped, measure disk costs or establish a tail latency gain.

The first relay prototype used default TCP buffering and made uploads
take about 21 seconds. A same-binary control compared two ordinary
relay runs with two `TCP_NODELAY` runs. The four upload times in order
were 18.14, 1.38, 1.36 and 17.72 seconds. Even with `TCP_NODELAY`, the
counted serial uploads took 1.37–1.40 seconds at the median for each
setting. Keep the direct control when reporting elapsed time.

## Shared catalog

Use `verify-load-shared-v1` to decide whether to enable
[verification at the owners](QUORUM.md#verify-files-without-downloading-them).
Run on a dedicated Linux guest with only loopback, procfs and `getconf`.
Set `TMPDIR` on disposable scratch with at least 768 MiB available.
Use absolute paths to etcd and etcdctl 3.7.5 in `ETCD` and `ETCDCTL`.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example verify-load
release=native/service/target/release
"$release/examples/verify-load" "$release/forge-service" \
  --shared "$ETCD" "$ETCDCTL" --isolated-loopback > verify-team.jsonl
```

Use `--quick` for a four-call smoke test. The full command alternates
the order across five pairs. Each arm uses fresh owners, three voters,
one router, strict three-copy publication and one serial client. A
warm-up precedes 32 publications and 32 lookups of distinct actions that
reuse the same two 8 MiB dependencies. Require each `shared_trial_verified`
record, including six verified copies and refusal of a missing dependency.
Inspect **both** `shared_summary` records. Process success alone does
not require the screening thresholds to pass. For each phase the maximum
paired loopback RX ratio must be at most 0.10 and the median paired p95
ratio at most 1.10. Ratios divide owner verification by streamed checking.

### ARM64 Linux results

Five release pairs on one ARM64 Linux 7.3.9 guest. The measured service had SHA-256
`d802e7a2c4e2cd28f4365d97a85c5983096209a591b66ae6bb24d12f3bee3190`
before the revised rejection diagnostic and turnover integration. The
values are medians across five arms per mode, except the worst p99.
Latency is in milliseconds. With only 32 calls, p99 is the slowest call
in each phase. RX counts all loopback bytes including voter traffic. CPU
columns report ticks per phase at 100 Hz, summed by role before taking
the median. Peak owner is the busiest single owner in each arm.

| Phase | Check | RX bytes | p95 | p99 | Worst p99 | Router | Owners | Peak owner | Voters |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Publish | Streamed | 1,619,406,837 | 47.80 | 79.93 | 83.21 | 103 | 126 | 43 | 4 |
| Publish | Owner | 334,849 | 35.64 | 69.27 | 71.49 | 2 | 103 | 35 | 3 |
| Lookup | Streamed | 539,847,649 | 15.07 | 15.29 | 16.21 | 33 | 41 | 14 | 2 |
| Lookup | Owner | 152,706 | 10.97 | 11.17 | 19.40 | 1 | 32 | 11 | 2 |

Both phase screens passed. The paired median p95 ratio was 0.746 for
publication and 0.729 for lookup. In the worst lookup pair it rose to
1.228. Reducing loopback traffic can still coincide with a slower tail.
Each owner still reads and verifies data. The trial does not measure
sustained concurrent load, storage contention, an overloaded pool or
networked machines. Keep the option disabled by default.

The separate two-ack process tests exercise a standalone router, both
pool workers and a replacement worker during owner loss. They check
verified reads, refusal when a dependency is invalid, and actual copying
during repair. Set `FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` to the
same absolute binary paths, then run

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --test-threads=1 owner_verify::
```
