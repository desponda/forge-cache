# Rust compiler artifact reuse

`rust-artifact-reuse-v1` measures content-defined chunk reuse across five fresh builds of a fixed Rust library and executable. The fixture has four deterministic 64 KiB data banks and selects a bank at runtime. This gives both emitted artifacts enough data to span several CDC v1 chunks.

## Reproduce

Run from the repository root on a Unix host with Rust, a working host linker, a cached Cargo dependency set and `/bin/sh`. The fixture supervises each compiler group with nonblocking sockets and caps combined diagnostic output at 8 KiB.

```sh
cargo test --offline --locked --manifest-path native/Cargo.toml --no-default-features --example build_reuse
cargo run --offline --locked --manifest-path native/Cargo.toml --no-default-features --release --example build_reuse > run-1.txt
cargo run --offline --locked --manifest-path native/Cargo.toml --no-default-features --release --example build_reuse > run-2.txt
cmp run-1.txt run-2.txt
```

The driver accepts only `--help` and takes no source or compiler options. It invokes `rustc -vV` once and runs 20 compilations serially. Each compiler process group has at most 30 seconds within a shared 120-second compiler budget. After termination, the driver allows up to one additional second to reap the group leader. The driver reads at most 16 MiB plus one byte per artifact. It deletes completed stages and removes the private temporary root when it returns.

## Fixture and accounting

Each debug profile starts with empty reuse ledgers and fresh build directories. The executable links against the rlib emitted in its own directory. Both artifact types use edition 2024, optimization level 2, one codegen unit, and split debug info disabled. Off and on use `debuginfo=0` and `debuginfo=2` respectively. The fixture fixes the locale, time zone and source epoch. It remaps the build directory in compiler output and strips the directory prefix from object paths in the macOS linker debug map. The measured executable is the linked file, with any separate debug sidecars excluded.

| Step | Input change | Expected relationship to preceding build |
| --- | --- | --- |
| Base | Compile initial sources and data | First observation |
| Repeat | Recreate identical inputs in a new directory | Same rlib and executable digests |
| Code edit | Change a library arithmetic constant | Both digests change |
| Data edit | Flip one bit at byte 8192 of bank 2 | Both digests change |
| Caller edit | Change an executable-only arithmetic constant | Same rlib digest, different executable digest |

The model records logical bytes, bytes unique by whole SHA-256 digest, bytes unique by CDC v1 chunk, and chunk bytes unique within each placement group. All chunks of an object go to the group selected by the first byte of the whole digest modulo the group count, matching the initial placement in the [placement reuse experiment](../native/examples/placement_reuse.rs). With one group, group-local and global indexes see the same chunks. With eight groups, identical chunks in different groups each contribute to stored bytes. Prior bytes are measured against earlier observations before inserting the current artifact. New bytes count a repeated chunk once per index. The report gives separate ledgers by artifact type and a pooled ledger for each debug profile.

`rust-artifact-affinity-v1` replays the same chunks and whole digests through a second policy. It takes the lexicographically smallest full chunk digest, interprets it as a big-endian integer and uses its remainder modulo eight to place the entire artifact. The low three bits of the last byte give that remainder. At one group both policies equal the global baseline. At eight, a shared chunk can improve reuse if both objects choose the same group, while a changed minimum can put nearly identical artifacts in separate groups.

The compiler report calls this policy `min_chunk_digest`. The synthetic corpus report calls its first-byte reduction `min-chunk`. Both select a minimum over full digests before taking a remainder. They can place objects with different minima together in different combinations, so the same input could have different stored bytes and group load under the two policies. See the [policy comparison](AFFINITY.md#policy-and-workload-scope).

The `placement` lines list stored bytes and distinct whole objects per group in group order, including empty groups. Peaks show the absolute load on the busiest group by each measure. One artifact always needs one group under either policy. `build_fanout` counts the distinct groups needed to read the library and executable together in one step. `series_fanout` counts the groups used over all steps of the corresponding ledger. These counts exclude metadata and replication.

## Local evidence

Three original runs produced identical reports on ARM64 macOS 27.2.1 (26B131) with rustc 1.101.0 (`4fe83d837d4fb63f0c49e9bf5c74ea07cb8ced25`), LLVM 23.1.8 and Apple linker `ld-27106.1`. The third used a different temporary parent containing a space and a comma. The original report SHA-256 was `2c81fa7561388b6f6af12cb11fecb9d39b4b379e95dded62ee19f244d02ce727`. Each clean repeat added zero chunk bytes. Each caller-only edit preserved the preceding rlib digest.

| Debug | Artifacts | Logical bytes | Whole-digest bytes | Global and one group | Eight groups | Extra bytes at eight |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Off | rlib | 1,348,400 | 809,040 | 521,550 | 631,307 | 109,757 |
| Off | Executable | 3,692,080 | 2,953,664 | 966,012 | 2,263,906 | 1,297,894 |
| Off | Pooled | 5,040,480 | 3,762,704 | 1,487,562 | 2,895,213 | 1,407,651 |
| On | rlib | 1,352,200 | 811,320 | 523,119 | 701,563 | 178,444 |
| On | Executable | 3,695,200 | 2,956,160 | 950,700 | 2,956,160 | 2,005,460 |
| On | Pooled | 5,047,400 | 3,767,480 | 1,473,819 | 3,657,723 | 2,183,904 |

With debug enabled, each edited executable landed in a previously unused group even though at least 614,072 of its bytes matched earlier global chunks. The eight-group executable ledger therefore matched the whole-digest ledger. With debug disabled, the executable code edit stayed in the baseline group and reused 689,758 bytes in both models.

An initial diagnostic without the macOS linker prefix option found different digests for the unchanged debug executable. Its Mach-O debug map recorded distinct absolute object paths, and its linker UUID also differed. The final run keeps the linker prefix option fixed across every build and still fails if the expected exact-repeat digests differ.

## Affinity results

Two extended reports on the same toolchain matched byte for byte, including a run under a different temporary parent. The extended SHA-256 was `bc5f48d220e840c70eef5a3ef69a136fff702f24c060b3beedc984500d9df1e0`. Filtering out the added lines below reproduced the original report exactly.

```sh
rg -v '^(placement_model|affinity|placement |build_fanout |shared_anchor )' run-1.txt
```

| Debug | Artifacts | Global and one group | Whole digest, eight groups | Affinity, eight groups | Affinity change |
| --- | --- | ---: | ---: | ---: | ---: |
| Off | rlib | 521,550 | 631,307 | 809,040 | +177,733 |
| Off | Executable | 966,012 | 2,263,906 | 1,574,148 | −689,758 |
| Off | Pooled | 1,487,562 | 2,895,213 | 2,383,188 | −512,025 |
| On | rlib | 523,119 | 701,563 | 811,320 | +109,757 |
| On | Executable | 950,700 | 2,956,160 | 1,646,394 | −1,309,766 |
| On | Pooled | 1,473,819 | 3,657,723 | 2,457,714 | −1,200,009 |

Pooled bytes fell 17.7% with debug off and 32.8% with debug on. Both library ledgers lost all cross-build chunk reuse under affinity because each distinct library version landed in a different group. Every paired build read would touch two groups under either policy.

| Debug | Pooled policy | Series fanout | Peak stored bytes | Peak distinct objects |
| --- | --- | ---: | ---: | ---: |
| Off | Whole digest | 5 | 787,074 | 2 |
| Off | Affinity | 5 | 787,074 | 2 |
| On | Whole digest | 6 | 739,040 | 2 |
| On | Affinity | 5 | 907,354 | 3 |

The debug-on pooled peak rose 22.8% even as total bytes and series fanout fell. The executable accounted for all three objects on the busiest affinity group.

### Single shared anchor

The driver also replays constructed digest evidence for 64 two-chunk objects. Each has one unique 64 KiB chunk and the same 64 KiB minimum chunk. The modeled whole digests span the groups evenly by construction.

| Policy | Stored bytes | Peak group bytes | Peak distinct objects | Series fanout |
| --- | ---: | ---: | ---: | ---: |
| Global or one group | 4,259,840 | 4,259,840 | 64 | 1 |
| Whole digest, eight groups | 4,718,592 | 589,824 | 8 | 8 |
| Affinity, eight groups | 4,259,840 | 4,259,840 | 64 | 1 |

Affinity saves seven copies of the common chunk, or 458,752 bytes, while increasing the peak group load to 7.22 times the whole-digest peak. This case isolates the skew one common minimum can create. The compiler sample cannot establish its frequency in build traffic.

The compiler sample covers one generated crate, fixed high-entropy embedded data, and one compiler and linker combination. Both models count payload before compression and replication. Cache behavior, metadata, allocator overhead and device writes are outside the measurements. In a CAS, choosing the group from artifact chunks also requires a way to resolve an existing object by its whole digest. This experiment does not model that lookup or placement changes during growth and recovery. ARM64 Linux ELF artifacts remain unmeasured. See the [verification guide](VERIFICATION.md) for service evidence.
