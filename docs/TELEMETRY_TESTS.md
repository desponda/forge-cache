# Native telemetry verification

The Linux integration target exercises the real service over IPv4 loopback. Each
test creates disposable directories and bounds child startup, response bodies,
RPCs and cleanup. The RAM fixtures use a scripted Rust ByteStream owner so the
test controls data, EOF and cancellation independently of the frontend. The
mirror fixture uses six actual owners and their stored data. It pauses only its
own supervised owner through a Linux PID file descriptor.

## Run

From the repository root on ARM64 or x86-64 Linux, use the locked Cargo cache,
IPv4 loopback, a mounted `/proc`, PID file descriptor support, `/bin/sh` and
a writable local temporary filesystem.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test telemetry -- --test-threads=1
```

To check the existing supporting suites and the new target:

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service frontend::ram::tests
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service frontend::metrics_http::tests
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml \
  --test wave_integrity --test recovery_transfers --test repair_stall_bounds
```

## Traceability

| Legacy assertion | Replacement witness | Supporting checks |
| --- | --- | --- |
| Mirror exposition, dispatch and rotation | [Mirror process fixture](../native/service/tests/telemetry/mirror.rs) checks exact synthetic digest groups, all 32 samples and eight counter types, initial zeroes, peer rotation, duplicate batch response positions and ByteStream bytes. The shared client verifies each returned digest, status and payload in request order. | [Wave integrity](../native/service/tests/wave_integrity.rs) checks strict refusal and durable two-ack recovery separately. |
| Mirror timeout, cooldown and durable recovery | The mirror test witnesses the owned process stop before reading. It checks the timed-out peer, fallback selection, two skipped writes, a bad batch item, ByteStream committed size, increasing repair failures and exactly two completions. Every expected counter and all three owner readbacks must match. It checks the port conflict while the owner is offline, reads the repaired bytes after owner restart, requires all-zero counters on router restart, and reads through a router with metrics disabled. | [Recovery transfers](../native/service/tests/recovery_transfers.rs) verifies transfer deferral with three held uploads and repair progress with two. [Repair stall bounds](../native/service/tests/repair_stall_bounds.rs) checks cross-group repair isolation. |
| RAM metrics config, admission and faults | [RAM process fixture](../native/service/tests/telemetry/ram.rs) checks disabled metrics, zero-budget counters, bad and conflicting ports, exact ordered gauge and counter exposition, verified full hits, cached and uncached ranges, first- and second-hit admission, eviction, missing and corrupt replies, and invalid resource scope. It witnesses owner dispatch and cancellation after data was queued before EOF. A second attempt sends the same valid bytes followed by non-OK trailers and must expose no payload or cache entry. | [RAM unit tests](../native/service/src/frontend/ram.rs) cover admission and verified fills. [Live growth reads](../native/service/tests/live_growth/frontend.rs) check resident and fill counters across membership changes. |
| Shared HTTP access and connection budget | [HTTP process checks](../native/service/tests/telemetry/http.rs) require HTTP 200, the exact media type, no-store, and a 16 KiB body cap. Method, route, Host and Origin refusals have empty bodies. The cap test keeps four partial requests alive while the fifth closes without response bytes, waits for the four to expire, then requires an exact unchanged scrape. The RAM invalid route includes a digest in the query. | [HTTP unit tests](../native/service/src/frontend/metrics_http.rs) verify exact route and loopback policy, ambiguous headers, report overflow and empty 503 replies. |
| Coalescing cold waves | The RAM cold-wave test holds the same 64 KiB plus 19 byte objects. It requires four owner calls with coalescing disabled and one owner call with three joins when enabled. The fifth reader is refused before owner release. The four admitted readers receive exact bytes in nonempty bounded frames, and every counter is reconciled. | RAM unit tests check cancellation handoff, shared errors, and the key cap independently. |
| Coalescing faults and eight cancellation waves | The RAM fault cases exercise driver cancellation with three surviving readers, fifth-reader refusal, a partial read while EOF is held, separate sole-reader cancellation, an exact four-client data-loss fanout, and second-hit readmission. Eight two-flight waves require one cancelled owner response, one unaffected verified flight, exact join and failure deltas, two subsequent verified owner reads and then a hit for the cancelled key. | RAM unit tests retain detailed same-future handoff, last-cancel cleanup, and retry checks. |

## Timing and driver differences

| Boundary | Rust verification |
| --- | --- |
| Process startup and gRPC connection | Startup retains the 10-second ready-line limit. The address must be a nonzero IPv4 loopback port, and optional metrics announcements must match configuration. Rust also checks a 5-second gRPC connection interval for all fixtures. This was explicit only in the Node coalescing script. |
| Process exit and negative startup | The RAM tests require clean exit within 3 seconds of SIGTERM. Invalid RAM listen configuration must exit with code 1 and no readiness output within 5 seconds. Mirror shutdown and restart use supervised kills with a 5-second exit wait, and the owner-port conflict retains the 10-second startup limit. |
| Mirror request, pause and recovery | Wire calls remain bounded at 12 seconds. The paused owner must report stopped within 2 seconds with 10 ms observation polls. Each failure or completion observation is bounded at 15 seconds and polls at 150 ms. Recovery proceeds on the observed counters and successful owner readback. |
| HTTP request and slow sockets | Single scrapes use 5 seconds for both suites, compared with 8 seconds for the legacy mirror scrape and 5 for RAM. Rust bounds opening the held sockets and refusing the fifth to 3 seconds total, tighter than the per-socket Node setup. Expiry is checked within 7 seconds from setup for mirror and 8 for RAM. The server itself has a 5-second partial-request timeout. |
| RAM metrics read and cancellation | Wire calls use 5 seconds, including invalid resources. Dispatch of the held owner call and release after cancellation each retain the 3-second watchdog. Exact cancellation counters are then observed within 4 seconds. |
| Coalescing read, saturation and cancellation | Reads remain bounded at 10 seconds. Owner dispatch, joins, slot release and cancellation use 4-second event bounds. The fifth reader must be refused within 5 seconds while the other readers remain held. Busy scrape polling retains a 5-second bound and 10 ms interval. |

Tokio task abort replaces the Node client's local CANCELLED result. The wire
witness is closure of the scripted upstream response and the exact failure
and admission counters. The failed-trailer case independently observes that
no payload reaches the reader even after the owner queues all expected bytes.
Per-RPC retries are absent in both drivers. This replacement covers service
behavior over loopback. JavaScript client interoperability is outside this
fixture's evidence.

Linux CI runs `telemetry` in the service's default Cargo test suite.
For traceability, revision `4b8ebbf` still contains the retired drivers
`scripts/native-mirror-metrics.mjs`, `scripts/native-ram-metrics.mjs`
and `scripts/native-ram-coalescing.mjs`. These fixtures use synthetic
local traffic and provide process-level evidence within one host.
