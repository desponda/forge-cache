# Live prefill source policy

Run the [Rust CLI fixture](../native/service/tests/prefill_policy.rs) on Linux:

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --test prefill_policy -- --nocapture
```

The fixture runs a router and six standard owners on IPv4 loopback. Two short payloads are seeded directly into surviving source stores, one per old triple. Their fixed digest buckets move to a proposed third triple of weight 2. The fixture reads all three staging stores directly to check the expected bytes and the absence of objects that have yet to be copied.

| Case | Expected behavior |
| --- | --- |
| Invalid `FORGE_PREFILL_DEFER` values | Reject `2`, `-1`, the empty string and `true` before opening target stores. |
| Two stopped members in one triple | With `FORGE_PREFILL_DEFER=1`, report the first deferral and fail on the second unavailable source. |
| One stopped member in each triple | Finish the pass, report two deferred sources and copy both surviving objects, totaling nine bytes. |
| Budget of one object | Copy four bytes, report one deferral and exhaust the budget. Resume on the same stage with both owners still stopped. Copy five bytes and report just the second deferral. A subsequent pass starts from the beginning and copies zero objects. |
| Explicit strict value `0` | Fail on the first unavailable member without recording a deferral. |
| Source enumeration disabled | A reachable owner started without `FORGE_PREFILL_SOURCE=1` fails with `Unimplemented` even when deferral is enabled. |

Deferral is advisory progress. Follow the [live prefill procedure](VERIFICATION.md#live-prefill) for cursor completion, a fresh strict sweep after recovery and offline publication.

The fixture uses synthetic data and private temporary paths. Child operations have 15-second deadlines within a 90-second test deadline, with up to 4 KiB captured per output stream. Cleanup signals and reaps children and preserves the temporary root if a child cannot be reaped in the cleanup window. This test checks staging and resume. The [growth outage fixture](GROWTH_OUTAGE.md) verifies cutover and payload reads after restart.
