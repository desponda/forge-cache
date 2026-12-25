# Cluster owner pressure and recovery

Run this fixture to check that an explicit owner write error stays visible to a client of the two-ack router. It uses two local shards with three owners each, an action store and synthetic bytes. The faulted owner is last in one triple so the two preceding owners can commit before it refuses. The other triple processes independent writes and continues to serve verified bytes.

## Run

Run the Rust integration test on Linux. Cargo builds the service automatically. Use release mode to match the historical manual invocation, or omit `--release` for a debug correctness run. [Cluster pressure test](../native/service/tests/cluster_pressure.rs)

```sh
cargo test --locked --release --manifest-path native/service/Cargo.toml \
  --test cluster_pressure -- --nocapture
cargo test --locked --release --manifest-path native/service/Cargo.toml \
  --test cluster_pressure -- --ignored --exact quota_only --nocapture
```

The default test runs both cases. The file-size case uses `/bin/sh` and `/proc/self/limits` to verify both limits in bytes before it ignores SIGXFSZ and starts the disposable owner. The explicit quota-only test skips this setup. Run both cases to collect file-write fault evidence. The historical Node driver used a Python launcher and a `--quota-only` argument.

Each completed case prints its JSON results alongside the test harness output. The final `completedCases` summary is emitted after cleanup succeeds. It reports `["quota","fsize"]` for the default test and `["quota"]` for the quota-only test.

Each run creates private directories under the temporary directory and binds loopback listeners on ephemeral ports. The stores have small logical limits, and the fixture writes only fixed synthetic data.

## Expected behavior

| Case | Fault | Expected client result |
| --- | --- | --- |
| Configured quota | The last member reaches its 2.25 MiB admission limit after seeding. | BatchUpdateBlobs reports `RESOURCE_EXHAUSTED` for the affected item and succeeds for the item routed to the other shard. ByteStream Write returns `RESOURCE_EXHAUSTED`. |
| Quota with a disconnected peer | The middle member is stopped and the last member continues serving at its admission limit. | The affected BatchUpdateBlobs item and ByteStream Write still return `RESOURCE_EXHAUSTED`. Independent writes on the other shard succeed. |
| Short payload write | The last member has `RLIMIT_FSIZE` set halfway into the next 256 KiB chunk. The launcher ignores SIGXFSZ in that child, allowing the short write to reach an EFBIG return. | Both RPCs fail with `INTERNAL`. The owner stays responsive to reads of seeded data. Its segment contains the seed and exactly 128 KiB of an unpublished suffix. |

The fixture calculates initial shard placement independently from the digest and checks bytes directly on the owners. With all owners connected, the first two owners contain both refused objects and the pressured member misses both. Under the combined fault, the first owner contains both new objects, the quota-limited member misses them, and the middle member also misses them when reopened. The fixture requires zero entries from [repair status](REPAIR_STATUS.md) while the faults still prevent healing.

After the fixture stops the pressured member, `QueryWriteStatus` must return `NOT_FOUND` for the refused uploads. A fresh upload during this transport outage must succeed and report complete. Repair status must show exactly this one pending digest at its logical size. The fixture verifies all three copies after restoration and observes the queue drain. It retries status reports only on a bounded readiness, busy or drain transition.

For the file-size case, stopped maintenance trims the 128 KiB suffix. The fixture reopens the same owner on the same port with its identity intact and without the fault. It waits for the router to observe the reopened member's missing entries before explicitly retrying the denied batch and stream uploads. All retries, including the combined quota and disconnect cases, must produce exact bytes on all three owners. The router must also return the seeded and unaffected objects intact. Each fault case has a 65-second budget.

The [two-ack policy](decisions/0009-rolling-restarts.md#success-rules) governs the expected wire results. The file limit tests an actual rejected file write without filling the test filesystem. Real volume exhaustion, independent storage failures and latency under sustained pressure require separate qualification.
