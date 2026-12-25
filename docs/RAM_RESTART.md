# Frontend RAM across authority and owner restarts

The Rust `router_recovery` fixture uses standard owners, a strict three-ack
authority and single-owner-style RAM frontends pointed at the authority. It
uses private stores on IPv4 loopback. Run from a clean Linux checkout with the
locked Rust dependencies cached.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test router_recovery -- --test-threads=1
```

Use the test name `ram_admission_boundary_survives_two_owner_and_authority_restarts`
as a filter for the boundary case. The other case gives two independent RAM
frontends disjoint resident keys and tests action and write recovery after an
authority crash.

## Boundary checks

- The frontend has a 2 MiB budget and uses first-hit admission. Seed two
  deterministic objects through the authority. One is exactly 2 MiB and the
  other is one byte larger. Both are below the separate 4 MiB admission
  ceiling. A durable action refers to the exact-fit object.
- The first full exact-fit read costs one owner ByteStream origin. Full reads
  of the larger object each cost one origin. A range crossing a 64 KiB boundary
  on the resident object costs zero, including immediately after each
  larger read. Every read checks exact bytes and clean EOF.
- Twice, kill and reap the authority and one owner. Keep the frontend and its
  original client transport alive. Open another client while the authority is
  down and require the resident bytes on both connections. The larger object
  must return `UNAVAILABLE` through the new client.
- Reopen the owner on the same port and directory, then restart the authority
  with `cluster-current`. Use the acknowledged action to observe reconnection
  before taking new counter deltas. Check full and range hits and repeated
  bypass reads through the original and fresh clients. Verify the restarted
  owner directly, then verify both full objects on every replica and inspect
  the stopped authority for the original action and no repair debt.

The fixture sums `forge_cache_bytestream_reads_total{role="origin"}` across
owners around each isolated successful read. Use deltas within one set of
running processes because an owner restart resets its counters. These counters
observe backend loads and include owner reads already served by the kernel page
cache. They do not count physical disk I/O. Readiness and bounded read-only
probes coordinate recovery independently of a fixed sleep. The experiment
covers process loss and reconnects on a single physical host. Persistent device
faults, power loss and independent-host availability remain
[release gates](PRODUCTION.md#evidence-required-before-release).
