# Frontend RAM load v1

The v1 case compares a disabled frontend RAM cache with a budget of 1 MiB.
It uses four readers and the shared Rust corpus of 132 256 KiB objects from
seed 42. The unmodified JavaScript workload definition yields the
fingerprint `94fb04ba4f84b54acfef7c38d79e1785ba81a7d97eadb2c08e1439129994254b`.
The Rust driver checks it before launching any child.

| Phase | Requests | Owner calls with RAM disabled | Owner calls with RAM enabled |
| --- | ---: | ---: | ---: |
| Serial warmup across four lanes | 4 | 4 | 4 |
| Hot repeated | 128 | 128 | 0 |
| Hot distinct | 128 | 128 | 0 |
| Cold distinct | 128 | 128 | 128 |
| Post-pollution | 4 | 4 | 4 |

Only the disabled hot-repeated phase allows owner joins. The other phases
require zero joins. Every successful read must have exact bytes in
nonempty frames of at most 64 KiB, the exact total size and a clean
terminal status. The driver finishes the current burst after a read
failure, retains every response from that burst and sends no further
phases for that trial. It reports verified throughput, nearest-rank
latencies including failed replies, and owner, frontend and client RSS
before, during and after each phase. Seeding, warmup, metrics scraping and
endpoint samples stay outside the measured phase interval.

The service and clients stay on IPv4 loopback. Each arm starts a fresh
owner and frontend, and pairs alternate disabled-first and enabled-first.
Calls have five-second deadlines and no write or read retries. Each arm
has a 120-second deadline. Services must exit cleanly on SIGTERM. The
shared process guard kills and reaps any child still running after an
error, deadline or interruption. The timed workload contains no owner
outage or reopen phase. Separate fixtures check those behaviors.
[RAM admission](../../../tests/ram_admission/real.rs) [Router recovery](../../../tests/router_recovery/boundary.rs)

## Invocation

Once the driver is wired, build with cached Cargo dependencies on Linux.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example replica-reads --bin forge-service
native/service/target/release/examples/replica-reads ram \
  native/service/target/release/forge-service 1
```

The pair count is one through eight and defaults to one. Each pair emits
one JSONL row with workload ID `native-ram-load-v1`, the pinned workload
hash, service binary hash, paired trials and the overall verdict. Rust
sets `generator` to `rust-tonic` and the legacy `node` field to null.
The existing `ram-load` example runs the other two workloads.

The driver registers `ram.rs` and calls `ram::run(binary, pairs)` before
the single-report dispatch. This subcommand writes one row per pair. The
crate root exposes the generated REAPI package as `api` for the shared
`ram-load/workload.rs` corpus module.

```sh
cargo run --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example ram-load -- native/service/target/release/forge-service 1
cargo run --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example ram-load -- native/service/target/release/forge-service 1 --shared-v3
```

Use the same Rust driver for timing and RSS comparisons. For cross-driver
parity checks, compare schedules, exact bytes and counters
against the [JavaScript driver from the pre-retirement checkout](https://github.com/desponda/forge-cache/blob/ebd8afbca9c592e6e6f5a980be6c7985593bd0b4/scripts/native-ram-load.mjs).
These short loopback results do not establish physical storage cost,
steady-state memory or host-loss recovery.
