# Second-hit frontend RAM admission

The [single-owner frontend RAM cache](FRONTEND_RAM.md) can require a second verified full read before retaining a payload. Enable the policy on a trusted loopback frontend and set its RAM byte budget.

    FORGE_FRONTEND_RAM_BYTES=67108864 FORGE_FRONTEND_RAM_ADMISSION=second-hit forge-service frontend 9101 9092

The default is `first-hit`, which admits an eligible object after the first verified full read. Unset the policy or set it to `first-hit` and restart the frontend to restore that behavior. A zero RAM budget still disables retention. This setting applies only to the single-owner frontend.

## Admission and eviction

The first eligible owner reply must pass the existing byte count, SHA-256 and successful stream termination checks. The frontend responds with the verified bytes and remembers only the exact digest and declared size. A second independently verified full owner read of that key consumes the marker and admits its payload. Overlapping reads can qualify if both owner replies complete verification. A partial read, miss, corrupt reply or cancellation before verification completes contributes no observation. Once the complete reply has been verified, its observation can survive a downstream cancellation. A resident hit can still serve full reads and ranges.

The probation ring holds at most 4,096 keys per frontend. A fresh first observation replaces the next ring slot, discarding its prior marker if present. A consumed marker leaves a vacant slot until that position comes around again. A forgotten key starts over. The ring and its index are allocated only with `second-hit` and a positive RAM budget. They hold metadata outside the configured payload budget. The payload byte budget, 4 MiB object limit, 4,096 resident-key limit, clock eviction and transfer admission remain in effect. Evicting a resident makes it qualify again. Restart clears residents and probation.

The [optional metrics endpoint](RAM_METRICS.md) counts both verified owner replies as fills. Only publication to the resident index affects the resident gauges.

This policy can protect a resident hot set while a scan reads other objects once. A working set that fits and quickly repeats takes an additional pass to warm. Scans that repeat within the probation window can still displace residents.

## Verification

Run on Linux from a clean checkout with the pinned Node dependencies installed.

    cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service frontend::ram
    cargo build --locked --release --manifest-path native/service/Cargo.toml
    node scripts/native-ram-admission.mjs native/service/target/release/forge-service
    node scripts/native-ram.mjs native/service/target/release/forge-service

The admission fixture uses one loopback owner with synthetic preloaded objects and checks every response byte. It scrapes the owner's ByteStream counters directly. All measured calls are serial, so the joined count must stay flat.

| Check | Owner origin reads with first-hit | Owner origin reads with second-hit |
| --- | ---: | ---: |
| Warm the one-slot cache with two reads of the hot object | 1 | 2 |
| Read 12 unique cold objects, interleaving a hot read after each cold read | 24 | 12 |
| Read a fresh four-object working set three times with space for all four | 4, 0, 0 | 4, 4, 0 |

The fixture also promotes a second-use cold key, verifies ordinary resident eviction and checks that the displaced hot key needs two verified fills again. A scripted owner checks partial responses, missing keys, corruption, truncation, terminal errors and cancellation before EOF. Unit tests cover probation rollover, exact key matching and requalification. These checks measure owner-read savings and the extra warmup cost for these sequences. They leave sustained RSS, real workload skew and latency under mixed traffic open.
