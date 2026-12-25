# Cluster mirror metrics

Set `FORGE_INVENTORY_PORT` on a cluster router to enable Prometheus text metrics on IPv4 loopback. The bound port must differ from every configured owner port, including those of offline members. Set it to `0` for an ephemeral port. The router prints the bound address after `inventory=` on its startup line.

```sh
FORGE_INVENTORY_PORT=9093 forge-service cluster "$ACTION_DIR" 9092 9101,9102,9103
curl --fail --silent --show-error http://127.0.0.1:9093/metrics
```

Use the router's printed address in the scrape URL. The HTTP Host must match the address, omitting the port when it is 80. Any process with access to the host's loopback listener can scrape it. The listener accepts only origin-form `GET /metrics` and rejects requests with an Origin header. It allows four active connections, caps the HTTP/1 header buffer at 8 KiB and the response body at 16 KiB, closes each connection after one request, and terminates stalled connections after five seconds. These caps are separate from the router's REAPI limits.

## Counter definitions

| Counter | Labels | Increment |
| --- | --- | --- |
| `forge_mirror_read_attempts_total` | `group`, `peer` | One foreground attempt to read from an owner. A batch subrequest counts once regardless of the number of positions. ByteStream range fetches and action dependency reads count full-object attempts. An attempt can fail before dispatch. |
| `forge_mirror_read_selected_items_total` | `group`, `peer` | One verified item selected from an owner for a batch read, ByteStream read, or action lookup. Repeated positions in a batch count individually. Multi-copy checks during action publication contribute attempts only. |
| `forge_mirror_deadline_failures_total` | `group`, `peer` | One foreground owner call observed by the router's availability logic as returning a deadline error. It can occur during a successful fallback or degraded upload. |
| `forge_mirror_skipped_calls_total` | `group`, `peer` | One owner call omitted because the two-ack policy used that owner's cooldown. A call that was attempted and then failed contributes no skip. |
| `forge_mirror_degraded_write_items_total` | `group` | One successful batch upload item or ByteStream upload for which the router durably recorded repair work before returning success. Retries of the same digest can contribute more than one event. |
| `forge_mirror_repair_completions_total` | `group` | One background repair job that verified every copy and completed the repair obligation. This includes jobs where all copies were already present. |
| `forge_mirror_repair_failures_total` | `group` | One attempted background repair job that failed. Retries can increase this counter for the same queued digest. Deferred work and failures to read the queue have no attributed job. |
| `forge_mirror_repair_transfer_deferrals_total` | `group` | One paced background job that could not reserve a transfer while leaving one spare. The obligation remains pending. This excludes work skipped during group cooldown. |

Labels are zero-based ordinals in the committed group and port order. Use [cluster health](HEALTH.md) to map them to ports. There are at most 128 series. Counters start at zero and reset on router restart. Scrapes read the counters independently and can overlap updates. The router can select a verified source before a later request cancellation. Background repair traffic contributes to the repair counters. Queue depth, payload integrity across all owners, latency and physical I/O require separate observations. [Rolling restart policy](decisions/0009-rolling-restarts.md) · [Production requirements](PRODUCTION.md)

## Verification

From a clean checkout on Linux with the locked Cargo dependencies cached:

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml mirror_metrics
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test telemetry -- mirror::
```

See the [telemetry fixture guide](TELEMETRY_TESTS.md) for prerequisites
and assertion coverage.

The fixture checks zeroed series, both groups, duplicate read positions, replica rotation and a verified ByteStream read. It stops a connected owner to trigger a deadline, confirms fallback and cooldown skipping, and checks degraded upload and repair counters against known bytes. It restores the owner and reads repaired bytes directly from the complete triple. It also checks HTTP restrictions, stalled scrape connections, process counter reset and startup with metrics disabled.
