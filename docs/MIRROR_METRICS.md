# Cluster mirror metrics

Set `FORGE_INVENTORY_PORT` on a serving `cluster` or `quorum-router` to enable
Prometheus text metrics on IPv4 loopback. Omit the variable to leave metrics
disabled. Use `0` for an ephemeral port. The bound port must differ from the
gRPC listener and configured owner ports, including offline owners. A quorum
router also reserves the voter ports. The router prints the metrics address
after `inventory=` on its startup line.

```sh
FORGE_INVENTORY_PORT=9093 forge-service cluster "$ACTION_DIR" 9092 9101,9102,9103
curl --fail --silent --show-error http://127.0.0.1:9093/metrics
```

With [router RAM](ROUTER_RAM.md) enabled, the same report includes [RAM metrics](RAM_METRICS.md) once per process. A resident hit increments the RAM counter without selecting an owner. With RAM disabled, the mirror report is unchanged.

Use the router's printed address in the scrape URL. The HTTP Host must match the address, omitting the port when it is 80. Any process with access to the host's loopback listener can scrape it. The listener accepts only origin-form `GET /metrics` and rejects requests with an Origin header. It allows four active connections, caps the HTTP/1 header buffer at 8 KiB and the response body at 16 KiB, closes each connection after one request, and terminates stalled connections after five seconds. These caps are separate from the router's REAPI limits.

For a shared catalog, use the acknowledgement policy recorded at enrollment.
See the [quorum router guide](QUORUM.md#loopback-router-metrics) for startup and
status commands. Each scrape exposes the last committed group prefix installed
by that router. After a committed append, the series for the new group appear
as each router learns the commit. Prior groups keep their ordinals and counters.
Prepared and aborted destinations add no series. Scraping requires no calls to
the catalog or owners, so routers can report different prefixes during cutover.

## Counter definitions

| Counter | Labels | Increment |
| --- | --- | --- |
| `forge_mirror_read_attempts_total` | `group`, `peer` | One foreground attempt to read from an owner. A batch subrequest counts once regardless of the number of positions. ByteStream range fetches and action dependency reads count full-object attempts. An attempt can fail before dispatch. |
| `forge_mirror_read_selected_items_total` | `group`, `peer` | One verified item selected from an owner for a batch read, ByteStream read, or action lookup. Repeated positions in a batch count individually. Multi-copy checks during action publication contribute attempts only. |
| `forge_mirror_deadline_failures_total` | `group`, `peer` | One foreground owner call observed by the router's availability logic as returning a deadline error. It can occur during a successful fallback or degraded upload. |
| `forge_mirror_skipped_calls_total` | `group`, `peer` | One owner call omitted because the two-ack policy used that owner's cooldown. A call that was attempted and then failed contributes no skip. |
| `forge_mirror_degraded_write_items_total` | `group` | One batch upload item or ByteStream upload for which the router confirmed recording durable repair work. The counter can advance before the client receives success, including when the client disconnects after publication. Retries of the same digest can add another event. |
| `forge_mirror_repair_completions_total` | `group` | One background repair job that verified every copy and completed the repair obligation. This includes jobs where all copies were already present. |
| `forge_mirror_repair_failures_total` | `group` | One failed background copy attempt or one verified item in a retirement batch whose result returned an error. Retries can increase this counter for the same queued digest. Deferred work and failures to read the queue have no attributed job. |
| `forge_mirror_repair_transfer_deferrals_total` | `group` | One paced background job that could not reserve a transfer while leaving one spare. The obligation remains pending. This excludes work skipped during group cooldown. |

Labels are zero-based ordinals in the committed group and port order. Use [cluster health](HEALTH.md) to map them to ports. There are at most 128 series. Counters start at zero and reset on router restart. Scrapes read the counters independently and can overlap updates. The router can select a verified source before a later request cancellation. Background repair traffic contributes to the repair counters. Queue depth, payload integrity across all owners, latency and physical I/O require separate observations. [Rolling restart policy](decisions/0009-rolling-restarts.md) · [Production requirements](PRODUCTION.md)

For quorum routers, retain each scrape's router identity. Upload retries,
failed repair attempts and deferrals for the same digest can appear on more
than one router. Completion credit requires a confirmed deletion of the exact
ticket revision. For example, if two routers verify the same ticket, only the
router that confirms its deletion increments `repair_completions_total`. A
lost deletion reply can leave the ticket removed with no completion credit.
A later ticket for the same digest can earn its own credit. Use a successful
`quorum-status` for the current catalog-wide debt count.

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
