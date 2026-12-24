# Owner allocation under churn

`owner-allocation-v1` compares the same writes on two fresh loopback owners using FIFO. The first run uses capacity polls. The second also keeps one inventory cursor open through the write phase. The fixture checks both revision accounting and filesystem observations.

## Run

Build the owner and install the locked Node dependencies as described in the [verification guide](VERIFICATION.md#rust-reapi-service). Select the test filesystem with `TMPDIR` and capture the JSON lines outside the disposable stores.

    node scripts/native-allocation-load.mjs native/service/target/release/forge-service > allocation.jsonl

The fixed default runs 16 replacements per owner. It seeds one protected 4 KiB blob, one replaceable 4 KiB blob and 34 action results referring to the protected blob. One action carries 16 KiB of synthetic auxiliary metadata and is overwritten with an equal-length result on each turn. The byte quota is 27,500 bytes, consisting of 8,192 segment bytes and 19,308 encoded action bytes. The independent expectation is one tail replacement per turn, verified by the retention counters and by checking that the previous blob is absent. The new blob, protected blob and action results must retain their exact contents through churn and reopen.

After churn, the fixture closes and reopens the owner to check the full store. It then runs stopped `maintenance evict` on the last replaceable blob. The command must reclaim a 4,096-byte segment tail and leave all action results valid. A second reopen must show 4,096 bytes of admission headroom and preserve the protected blob and every action result.

## Read the measurements

Each live record includes the revision's admission, count and charge fields. It also includes apparent file length and allocated bytes, independently reconciled with the file sizes and 512-byte block counts from `stat`. Filesystem availability is a separate sample and can describe a shared volume. The stopped records sample the files without an open owner. See the [capacity guide](CAPACITY.md) for the interpretation of each field.

`replacementMs` measures the client round trip for the pressured CAS write, including eviction, tail truncation and publication. `actionUpdateMs` measures one action overwrite round trip. `readyMs` measures process launch through the listening address and includes reopen and ownership tracking startup. `evictMs` is the complete offline command time, including process startup, audit, commit, truncation and exit. The summary reports the maximum sampled index allocation and the minimum, median and maximum operation times. The allocation maximum applies to the checkpoints sampled after each turn.

## Initial observations

Three paired runs on commit `6fa0bf95f1537e9e548f564689c4525d5a7c8af5` used Node 24.24.0 and an ARM64 macOS compatibility debug build with the default host temporary filesystem. The compatibility changes enabled the Unix storage module and adapted the cluster diagnostic socket for macOS. This workload exercised the local owner only. To reproduce the workload with a Linux debug build, use `native/service/target/debug/forge-service` in the command above.

All six stores showed the following index allocation in bytes. The file lengths matched their allocated bytes at these checkpoints.

| Checkpoint | Without a pinned cursor | With one pinned cursor |
| --- | ---: | ---: |
| Seeded | 1,589,248 | 1,589,248 |
| Maximum sampled during churn | 1,589,248 | 2,641,920 |
| After first stop | 3,686,400 | 4,747,264 |
| After first reopen | 3,686,400 | 4,747,264 |
| After offline eviction and second reopen | 3,686,400 | 4,747,264 |

Logical headroom was zero throughout churn in every store. Offline eviction increased it by 4,096 bytes, reduced segment allocation from 8,192 to 4,096 bytes, and left observed index allocation unchanged. A physical space budget therefore needs to include the index independently of reclaimable payload and admission headroom.

Per-run median replacements ranged from 20.6 to 22.6 ms without a pin and from 20.3 to 59.4 ms with a pin. Per-run median action updates ranged from 5.9 to 6.5 ms and from 6.8 to 13.4 ms respectively. Offline eviction took 88.4 to 143.1 ms without a pin and 69.5 to 141.1 ms with a pin. The slower third pinned run is included. These serial runs use fixed mode order and 16 timing samples per operation per mode. They provide file footprint observations and bounded command times for this fixture. Linux volume behavior, device writes, latency under concurrent traffic and the [production endurance gates](PRODUCTION.md#evidence-required-before-release) remain open.
