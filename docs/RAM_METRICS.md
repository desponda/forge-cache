# Frontend RAM metrics

A [cluster router](ROUTER_RAM.md) emits these same process-wide series alongside mirror metrics on `FORGE_INVENTORY_PORT` when RAM is enabled. The single-upstream frontend can expose its [volatile read-cache](FRONTEND_RAM.md) metrics on a separate IPv4 loopback listener. Set `FORGE_FRONTEND_METRICS_PORT` on the frontend process. Omit the variable to keep the listener off. Use 0 to allocate a free port.

    FORGE_FRONTEND_RAM_BYTES=67108864 FORGE_FRONTEND_METRICS_PORT=9093 forge-service frontend 9101 9092

When enabled, the startup line includes `metrics=127.0.0.1:9093` alongside the gRPC address. A bad port or failed bind prevents startup. The port must be distinct from the owner's port and the frontend's gRPC port. The metrics option does not turn on payload caching. With a zero cache budget, every sample reads zero.

Scrape the listener using `GET /metrics` and its loopback address as the Host header. The endpoint accepts HTTP/1 requests from trusted local clients. Cross-origin requests, a mismatched Host, and query strings are rejected. The eight fixed series expose aggregate counts without labels. The shared metrics transport caps response text at 16 KiB. The listener admits at most four concurrent connections, closes each after one request, and gives each connection five seconds. Excess connections are dropped. A scrape returns HTTP 503 with an empty body if the resident cache is busy updating its state.

    curl --fail --silent --show-error http://127.0.0.1:9093/metrics

## Series

The endpoint returns the following Prometheus text series. All names have the prefix `forge_cache_frontend_ram_`. Counters start at zero on every frontend restart.

| Suffix | Type | Meaning |
| --- | --- | --- |
| `resident_bytes` | Gauge | Payload bytes currently indexed in frontend RAM. |
| `resident_keys` | Gauge | Exact digest-and-size keys currently indexed in frontend RAM. |
| `hits_total` | Counter | Valid, admitted ByteStream reads that found a resident key, including range reads. |
| `misses_total` | Counter | Valid, admitted ByteStream reads that found no resident key, including reads that bypass fill eligibility. |
| `verified_fills_total` | Counter | Eligible owner replies that reach successful EOF and pass full size and SHA-256 checks. Concurrent fills for one key each count. |
| `failures_total` | Counter | Eligible owner reads that fail or are cancelled before the verified result enters the admission path. Includes dispatch errors, misses at the owner, malformed responses and timeouts during fill. |
| `evictions_total` | Counter | Resident entries removed by the cache clock. |
| `coalesced_joins_total` | Counter | Eligible cache misses that joined an existing [coalesced fill](RAM_COALESCING.md). Includes joined callers that later cancel. |

A verified fill counts once per eligible owner reply, including a first reply held on [second-hit probation](RAM_ADMISSION.md) and a concurrent reply that finds the same key already resident. Resident admission occurs when a payload is added to the resident index. A probation marker does not charge either resident gauge or cause an eviction. An admission can replace another resident entry and leave the gauges at the same values.

Process RSS also includes evicted payloads pinned by active readers, in-flight fills, metadata, allocator state and transport buffers. The hit and fill counters describe decisions inside the frontend. Delivery failure after a hit or completed fill can still prevent a client from receiving the response. A malformed request rejected before lookup, a transfer admission refusal, or an error on an ineligible relay does not increment the fill failure counter. Cache and counter state is local to each frontend process.

## Verification

Run the Rust metrics checks from a clean checkout on Linux with the
locked Cargo dependencies cached.

    cargo test --offline --locked --manifest-path native/service/Cargo.toml --bin forge-service frontend::ram
    cargo test --offline --locked --manifest-path native/service/Cargo.toml --test telemetry -- ram_metrics_report

Run the companion frontend cache and admission regressions with

    cargo test --locked --manifest-path native/service/Cargo.toml --test ram_admission

The metrics fixture compares exact text snapshots against the expected hit, miss, fill, failure and eviction transitions. It checks that the first verified reply under second-hit increments fills with zero resident keys and bytes, the second publishes the payload, and first sightings of another key leave the resident intact until that key qualifies. It covers an optional listener without caching, an invalid port, a port conflict, rejected HTTP requests and connection expiry. It verifies data and isolates missing, corrupt and cancelled fills. The RAM regression checks existing reads and stalled-reader behavior with metrics disabled.
