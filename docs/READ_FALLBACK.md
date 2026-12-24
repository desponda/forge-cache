# Bound the wait for a stalled replica

Set `FORGE_CLUSTER_READ_FALLBACK=1` on the trusted cluster router to try another replica if the primary has not returned a first ByteStream frame within 200 ms. The default is zero. Invalid values stop startup.

The router drops the pending attempt before opening the next one and reuses the same transfer slot and payload buffer. A local deferral leaves write health unchanged. If both alternatives fail, the deferred primary gets one final attempt with the ordinary five-second peer deadline. There are at most four sequential attempts. For a [range](decisions/0010-verified-ranges.md), each attempt must authenticate the entire requested block interval or the complete object before delivery. A slow stream after its first frame retains the original deadline. Batch reads, action validation and background repairs keep their existing behavior.

## Reproduce

    cargo build --release --locked --manifest-path native/service/Cargo.toml
    node scripts/native-degraded-read.mjs native/service/target/release/forge-service 2

Two alternating pairs in the [Linux workload environment](RAM_LOAD.md#linux-shared-fill-measurements) stopped the selected owner. With default settings, the first verified bytes arrived after 5,011 and 5,005 ms. With fallback enabled they arrived after 206 and 206 ms. Both cases verified the bytes and replica counters. The fixture also checks cancellation and preservation of the sole healthy copy. These four stalled calls do not estimate a production percentile. Busy peers can cause extra attempts on healthy storage.
