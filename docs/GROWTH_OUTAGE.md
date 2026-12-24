# Live prefill with one source stopped

The Linux integration fixture in [growth_outage.rs](../native/service/tests/growth_outage.rs) runs real service processes against private temporary stores. From a checkout that includes `FORGE_PREFILL_DEFER`, run:

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --test growth_outage -- --nocapture
```

The fixture sets `FORGE_PREFILL_SOURCE=1` on six owners in two triples and starts a router. It uses weight 2 for the proposed third triple. Six short payloads have fixed SHA-256 bucket assignments, including one moving object placed solely on the member that the fixture stops.

1. With that member stopped, a strict prefill to fresh staging stores must exit with an owner connectivity error.
2. With `FORGE_PREFILL_DEFER=1`, the same prefill against separate staging stores must report one deferred source, an unexhausted budget and two copies totaling nine bytes. Direct reads from all three targets verify the copies and the keys that must still be absent. The router handles reads during the outage, and all three members of the healthy triple store a write acknowledged during the outage.
3. After the stopped member restarts on the same port, strict prefill must copy the object unique to that member and the late write. Direct checks verify exact bytes on all targets. With owners and router stopped, `finish-growth` must publish generation 2 with four moved objects, three copies and zero remaining catch-up copies.
4. All nine owners and the router restart. Direct reads verify each moving object on each new mirror. Router presence checks and exact reads cover all six fixture keys.

A deferred prefill success describes partial progress. Restore the source and use strict prefill before the offline validation and publication step in this recovery sequence.

The fixture uses IPv4 loopback, caps captured output to 4 KiB per pipe, allows 15 seconds per child operation and sets a 90-second async deadline. Cleanup signals and reaps child processes. If a child cannot be reaped within the cleanup window, the fixture preserves its private root and prints the path. The fixture exercises one stopped source and a small deterministic dataset. It provides no throughput or outage-duration measurement.
