# Linux ARM64 owner verification

At four concurrent calls the owner served **9,431 warm reads/s** and
**5,672 repeated writes/s** at the median across six trials. The prior build
served 5,475 and 2,021. Read p99 fell from 1.125 to 0.672 ms. All 98,304
measured calls succeeded. This test reuses four hot 128 KiB objects on
one machine. It says little about fresh durable writes, cold storage,
multiple hosts or unrelated CPUs.

## Decision

Enable the existing RustCrypto `sha2` 0.10.9 library's `asm` feature for
Linux AArch64 in both manifests. That target previously used software
by default. The library checks for CPU support at runtime and retains
the software path. No CPU flag is forced on the server. Other targets
keep their existing selection. The CPU must still verify all the same
bytes. CDC boundaries, the wire digest, index format, segment sync and
commit policy stay unchanged.

The feature adds a target assembler build step. A native Linux toolchain
with a C compiler and archiver suffices. For a cross build, point Cargo's
`cc` build dependency at an assembler and archiver for the target. The
trial used `CC_aarch64_unknown_linux_musl=clang`,
`AR_aarch64_unknown_linux_musl=ar` and
`CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld`. A library
upgrade would also require a separate migration of the digest formatting
API in the service, verification tools and fixtures.

## Reproduce

Build the baseline at `cc45ce24af2e45d37258b5af8853409b03b7f2d7`
and the candidate at `5b5a79944f417dc051dd43c8d934f219f8bbf15c` in
separate clean trees. Use one release client from the candidate for both.
On Linux ARM64, set `BASE` and `ARM` to the two checkout paths. These commands
assume Cargo's default target directories.

```sh
cargo build --locked --release --manifest-path "$BASE/native/service/Cargo.toml" --bin forge-service
cargo build --locked --release --manifest-path "$ARM/native/service/Cargo.toml" \
  --bin forge-service --example guest-load --example io-compat
base=$BASE/native/service/target/release/forge-service
candidate=$ARM/native/service/target/release/forge-service
tools=$ARM/native/service/target/release/examples
"$tools/io-compat" "$base" "$candidate"
```

The compatibility check uses disposable stores under `TMPDIR`. Both
directions passed. It writes three distinct objects and an action, checks
the exact segment against a fixed byte count and digest, reopens with
the other executable and checks complete and ranged reads. It repeats
the uploads, checks the segment again, and verifies that changing the
large object's first byte prevents both a tail read and an action hit.
Two untouched objects must remain readable.

For each trial, start one executable with a new private directory and an
unused loopback port. Use the default owner settings. For example, run
`"$base" "$(mktemp -d)" 19090` and wait for readiness. In a second shell
with the same client path, run the commands below, then stop the owner
with SIGTERM and wait for a clean exit. Repeat with `"$candidate"`.
Run baseline first in odd pairs and candidate first in even pairs.

```sh
"$tools/guest-load" singleton 19090 128 1 >/dev/null
"$tools/guest-load" singleton 19090 2048 1
"$tools/guest-load" singleton 19090 2048 4
```

`guest-load-singleton-v1` seeds four 128 KiB fixtures starting at
`0x6f776e6572000000` and warms each connection. It runs one read phase
and one duplicate upload phase per invocation. Each lane owns a connection
and issues one singleton RPC at a time. One lane cycles through all four
objects. At four lanes each lane repeats its own object. The client checks
every status and read payload, then reads all objects back. A mismatch
or refusal fails the trial. Each phase has 2,048 RPC samples. Its wall
rate includes request construction, scheduling and checking replies.
Nearest-rank RPC times exclude request construction and reply checking.
The p99 tail has only about 20 samples per phase and trial.

## Measured results

Both clean release builds used Rust 1.101.0 targeting
`aarch64-unknown-linux-musl`. One Linux 7.3.9 ARM64 guest ran on an
Apple M6 with four virtual CPUs, SHA2 CPU support and 3 GiB guest RAM.
The 768 MiB virtual disk used ext4 with its default journal and
`noatime`. Each owner used the default 1 GiB logical limit, 65,536
objects and 262,144 references. The live corpus occupied only 512 KiB.
An isolated guest disk sample around each measured invocation, including
its setup, readback and final sync, showed zero additional sectors read
or written in all 24 windows. The sampler read `/sys/class/block/vda/stat`
before and after each invocation with a sync on each side. Reads served by
the page cache do not reach that counter. The guest measurements
cannot establish physical host writes, media wear or steady-state capacity.

The measured executables had these SHA-256 digests. Here `owner-main`
is the baseline and `forge-service` is the candidate. Check the build
revisions independently. The compatibility tool checks for distinct files
and can also be run with two copies of one build.

```text
a0cca4709f9f71dc75328d08e478e676a9292be053227026a8cf166d7ec114bb  owner-main
e8d6eaeb174bbb8460ee0c503f8afd34353d779f722daee792a26ea68ccdd3af  forge-service
203ed6e12e180bf53b23b0e047d6081bba72cacd0e5da8147e9147f5a1cab5a1  guest-load
f1fed18638eab49522e1acedfb28957c2df1652cb65de24291cf30f02bdf1a2d  io-compat
```

Each cell gives the median and range across trials. Latencies are in ms.

| Lanes | Operation | Build | Calls/s | p50 | p95 | p99 |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 1 | Read | Baseline | 2543 (2511–2563) | 0.354 (0.352–0.357) | 0.381 (0.375–0.419) | 0.483 (0.461–0.533) |
| 1 | Read | ARM | 4476 (4442–4532) | 0.186 (0.184–0.188) | 0.205 (0.200–0.208) | 0.264 (0.252–0.284) |
| 1 | Repeat | Baseline | 1537 (1497–1553) | 0.623 (0.620–0.626) | 0.694 (0.661–0.815) | 0.811 (0.769–1.153) |
| 1 | Repeat | ARM | 3252 (3215–3262) | 0.287 (0.286–0.289) | 0.305 (0.301–0.317) | 0.403 (0.381–0.414) |
| 4 | Read | Baseline | 5475 (4840–5545) | 0.672 (0.667–0.745) | 0.977 (0.942–1.202) | 1.125 (1.081–1.483) |
| 4 | Read | ARM | 9431 (9234–9584) | 0.375 (0.370–0.386) | 0.548 (0.532–0.562) | 0.672 (0.652–0.703) |
| 4 | Repeat | Baseline | 2021 (2002–2033) | 1.925 (1.917–1.935) | 2.447 (2.426–2.481) | 2.755 (2.686–2.803) |
| 4 | Repeat | ARM | 5672 (5568–5690) | 0.675 (0.670–0.692) | 0.960 (0.951–0.986) | 1.067 (1.048–1.117) |

<details>
<summary>All trials in baseline / ARM order</summary>

| Pair | Lanes | Operation | Calls/s | p50 ms | p95 ms | p99 ms |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 1 | Read | 2511 / 4494 | 0.355 / 0.185 | 0.419 / 0.208 | 0.533 / 0.264 |
| 2 | 1 | Read | 2555 / 4532 | 0.353 / 0.184 | 0.377 / 0.200 | 0.472 / 0.252 |
| 3 | 1 | Read | 2531 / 4507 | 0.356 / 0.185 | 0.386 / 0.202 | 0.491 / 0.264 |
| 4 | 1 | Read | 2531 / 4458 | 0.357 / 0.188 | 0.384 / 0.205 | 0.495 / 0.264 |
| 5 | 1 | Read | 2559 / 4451 | 0.352 / 0.188 | 0.377 / 0.204 | 0.474 / 0.266 |
| 6 | 1 | Read | 2563 / 4442 | 0.352 / 0.188 | 0.375 / 0.205 | 0.461 / 0.284 |
| 1 | 1 | Repeat | 1553 / 3247 | 0.620 / 0.286 | 0.663 / 0.314 | 0.779 / 0.403 |
| 2 | 1 | Repeat | 1497 / 3257 | 0.626 / 0.286 | 0.815 / 0.306 | 0.963 / 0.395 |
| 3 | 1 | Repeat | 1544 / 3262 | 0.623 / 0.287 | 0.674 / 0.301 | 0.770 / 0.407 |
| 4 | 1 | Repeat | 1514 / 3251 | 0.624 / 0.287 | 0.740 / 0.304 | 1.153 / 0.381 |
| 5 | 1 | Repeat | 1551 / 3253 | 0.622 / 0.287 | 0.661 / 0.303 | 0.769 / 0.403 |
| 6 | 1 | Repeat | 1530 / 3215 | 0.625 / 0.289 | 0.715 / 0.317 | 0.843 / 0.414 |
| 1 | 4 | Read | 5545 / 9234 | 0.667 / 0.386 | 0.942 / 0.562 | 1.103 / 0.703 |
| 2 | 4 | Read | 4840 / 9438 | 0.745 / 0.375 | 1.202 / 0.546 | 1.483 / 0.652 |
| 3 | 4 | Read | 5467 / 9304 | 0.671 / 0.379 | 0.985 / 0.550 | 1.114 / 0.677 |
| 4 | 4 | Read | 5513 / 9584 | 0.672 / 0.372 | 0.956 / 0.532 | 1.081 / 0.666 |
| 5 | 4 | Read | 5483 / 9430 | 0.668 / 0.375 | 0.992 / 0.541 | 1.137 / 0.656 |
| 6 | 4 | Read | 5461 / 9432 | 0.677 / 0.370 | 0.970 / 0.550 | 1.150 / 0.687 |
| 1 | 4 | Repeat | 2024 / 5690 | 1.919 / 0.670 | 2.431 / 0.954 | 2.739 / 1.048 |
| 2 | 4 | Repeat | 2019 / 5635 | 1.926 / 0.675 | 2.481 / 0.963 | 2.796 / 1.072 |
| 3 | 4 | Repeat | 2033 / 5568 | 1.917 / 0.692 | 2.426 / 0.986 | 2.686 / 1.106 |
| 4 | 4 | Repeat | 2026 / 5675 | 1.924 / 0.674 | 2.440 / 0.957 | 2.771 / 1.117 |
| 5 | 4 | Repeat | 2002 / 5668 | 1.935 / 0.676 | 2.475 / 0.967 | 2.690 / 1.063 |
| 6 | 4 | Repeat | 2011 / 5681 | 1.929 / 0.678 | 2.455 / 0.951 | 2.803 / 1.057 |

</details>

The larger working set, non-accelerated ARM hardware and sustained mixed
loads remain open. Measure time in payload sync and index commit separately
before attributing any fresh-write improvement to CPU selection.
