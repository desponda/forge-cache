# Owner allocation under churn

`owner-allocation-v1` compares the same writes on two fresh loopback owners using FIFO. The first run uses capacity polls. The second also keeps one inventory cursor open through the write phase. The fixture checks both revision accounting and filesystem observations.

## Run

From the repository root on Linux, build the release owner and the Rust replay driver. Select the test filesystem with `TMPDIR` and capture the JSON lines outside the disposable stores.

    cargo build --locked --release --manifest-path native/service/Cargo.toml --bin forge-service --example allocation-replay
    native/service/target/release/examples/allocation-replay native/service/target/release/forge-service > allocation.jsonl

Use the same release replay driver for both owner revisions in a timing comparison.

The fixed default runs 16 replacements per owner. It seeds one protected 4 KiB blob, one replaceable 4 KiB blob and 34 action results referring to the protected blob. One action carries 16 KiB of synthetic auxiliary metadata and is overwritten with an equal-length result on each turn. The byte quota is 27,500 bytes, consisting of 8,192 segment bytes and 19,308 encoded action bytes. The independent expectation is one tail replacement per turn, verified by the retention counters and by checking that the previous blob is absent. The new blob, protected blob and action results must retain their exact contents through churn and reopen.

After churn, the fixture closes and reopens the owner to check the full store. It then runs stopped `maintenance evict` on the last replaceable blob. The command must reclaim a 4,096-byte segment tail and leave all action results valid. A second reopen must show 4,096 bytes of admission headroom and preserve the protected blob and every action result.

## Read the measurements

Each live record includes the revision's admission, count and charge fields. It checks the segment and index apparent lengths and allocations against file metadata after each turn. It independently sums their 512-byte block counts and checks the capacity endpoint's `observedStorage.totalAllocatedBytes` against that sum. Apparent lengths include sparse regions. Allocation counts the blocks the filesystem reports for each file, and filesystem availability can describe a shared volume. The stopped records sample the files without an open owner. See the [capacity guide](CAPACITY.md) for the interpretation of each field.

`replacementMs` measures the client round trip for the pressured CAS write, including eviction, tail truncation and publication. `actionUpdateMs` measures one action overwrite round trip. `readyMs` measures process launch through the listening address and includes reopen and ownership tracking startup. `evictMs` is the complete offline command time, including process startup, audit, commit, truncation and exit. The summary reports the minimum, median and maximum operation times.

The index and combined allocation summaries include the sampled maximum during churn, the first turn at that maximum, and the allocation after stop, reopen and offline eviction. The final window covers eight replacements from the sample after turn 8 through turn 16.

| Window result | Observed behavior |
| --- | --- |
| `plateau` | Every sample in the final window has the same allocation. |
| `new-high-water` | A sample in the final window exceeds the earlier maximum. |
| `varied-without-new-high-water` | Allocation changed while staying within the earlier maximum. |

`flatTailSamples` records how many consecutive samples, counting backward from turn 16, equal the final allocation. A late new high-water mark can precede flat samples. The window records a finite observation. Longer workloads are needed to tell whether an index continues to grow.

### Linux observations

The historical Node driver ran against the release build at `3a52af2` on Linux ARM64 7.3.9 with four virtual CPUs, 4 GB RAM, tmpfs and Node 24.24.0. One pair began with 647,168 allocated index bytes in both arms. Across 16 replacements the maximum observed live allocation was 679,936 bytes without a cursor and 1,933,312 with the cursor pinned. Closing raised those values to 1,728,512 and 2,973,696 bytes respectively. Reopening preserved them. An offline eviction that reclaimed 4,096 segment bytes increased index allocation by 8,192 in the first arm and left it unchanged in the second. Count both files when sizing storage and allow for close-time allocation. This short run leaves longer-term reuse unproven.
## Combined allocation and high-water window

The historical Node driver run with total allocation reporting began with 655,360 allocated bytes per arm. Every checkpoint agreed with independent file statistics.

| Combined allocation | Without a pinned cursor | With one pinned cursor |
| --- | ---: | ---: |
| Maximum during churn | 688,128 B | 1,941,504 B |
| First turn at maximum | 1 | 16 |
| Final window | Plateau | New high-water mark |
| After reopen | 1,736,704 B | 2,981,888 B |
| Offline eviction change | +4,096 B | −4,096 B |

The unpinned index allocation grew by 8,192 bytes during eviction, more than the released segment space. A longer run is needed to bound steady-state consumption.
