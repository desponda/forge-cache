# Bound the wait for a stalled replica

Set `FORGE_CLUSTER_READ_FALLBACK=1` on the trusted cluster router to try another replica if the primary has not returned a first ByteStream frame within 200 ms. The default is zero. Invalid values stop startup.

The router drops the pending attempt before opening the next one and reuses the same transfer slot and payload buffer. A local deferral leaves write health unchanged. If both alternatives fail, the deferred primary gets one final attempt with the ordinary five-second peer deadline. There are at most four sequential attempts. For a [range](decisions/0010-verified-ranges.md), each attempt must authenticate the entire requested block interval or the complete object before delivery. A slow stream after its first frame retains the original deadline. Batch reads, action validation and background repairs keep their existing behavior.

## Reproduce

From the repository root on Linux with the locked dependencies cached, build the release driver and service. Choose a disposable filesystem with `TMPDIR`.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example replica-reads
native/service/target/release/examples/replica-reads fallback \
  native/service/target/release/forge-service 2
```

The optional pair count accepts 1–6 and defaults to four. The Rust client alternates the order of the baseline and fallback arms, uses fresh routers, and confirms owner suspension through Linux process state. It verifies the same range bytes and replica counters and checks that one stalled primary is retried after both alternatives miss. It also checks transfer-slot refusal, cancellation and recovery. Record the client driver with the `forge-degraded-read-v1` row. [Workload contract](../native/service/examples/replica-reads/README.md)

## Historical Linux measurements

Two alternating pairs with the Node driver suspended the selected owner. With default settings, the first verified bytes arrived after 5,011 and 5,005 ms. With fallback enabled they arrived after 206 and 206 ms. Both cases verified the bytes and replica counters. The same fixture checked cancellation and preservation of the sole healthy copy. These four stalled calls are descriptive samples. Busy peers can cause extra attempts on healthy storage. [Linux workload environment](RAM_LOAD.md#linux-shared-fill-measurements)
