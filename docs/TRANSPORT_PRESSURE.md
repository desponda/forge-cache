# Transport admission pressure

The Rust integration target drives the real owner and single-owner frontend
over IPv4 loopback. It uses Hyper without gRPC retries and observes HTTP/2
frames at the socket to distinguish queued work from transmitted work. The
wire driver observes only the first eight stream IDs per connection and keeps
fixed framing state. HTTP/2 and HPACK handling stay with Hyper.

## Terminal response ownership

With eight independent lanes, the client can see a completed unary response
before the transport drops the response wrapper. In the earlier implementation
that wrapper could still hold the eighth permit. The next request then received
a capacity refusal at the original eight-request limit.

The wrapper now stops producing frames on trailers, error or end of stream
and releases its own reference immediately. Every queued DATA buffer keeps
a separate reference to the same permit. A final slice can still hold that
permit after the wrapper is gone. Releasing at response construction would
allow a stalled client to accumulate uncharged data. Increasing the pool would
admit more requests without fixing the ownership error.

Run the lifetime tests alongside the wire tests. They exercise EOF, explicit
trailers, an error, cancellation, a final data frame and retained slices.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service incoming::admission::response_tests
```

## Run

From the repository root on Linux with the locked Cargo dependencies cached:

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test transport_pressure \
  -- --test-threads=1 --show-output
```

The fixture needs IPv4 loopback, `/bin/sh`, a mounted `/proc` and writable
local temporary storage. It generates its own 2 MiB payload and uses ephemeral
ports. The two connection-retirement checks run concurrently and wait for the
real 45-second service deadline. The test guards retirement at 60 seconds.
Child supervision owns cleanup through failure and assertion unwind.

## Traceability

| Historical Node assertion | Active Rust expectation |
| --- | --- |
| Eight incomplete unary requests and eight incomplete ByteStream Read requests | Spread each pool across two sockets, four streams per socket. Every admitted stream must transmit a 3 MiB prefix of a declared 4 MiB gRPC message without an end marker. The ninth request on a probe socket must receive HTTP 200 with gRPC RESOURCE_EXHAUSTED in the initial headers before sending any body or EOF. |
| Cancellation of incomplete requests | Drop the response futures while holding their request producers open. Observe an HTTP/2 CANCEL reset on every held stream. Probe the recovered unary pool with a successful empty FindMissingBlobs request and the Read pool with an INVALID_ARGUMENT result for an empty ReadRequest. |
| Eight retained batch responses, then disconnection | Wait for the server's SETTINGS acknowledgement on two zero-window sockets. Send requests one at a time and hold each successful response after its headers. Eight held responses must exhaust the unary pool. No stream credit or response DATA may appear. Drop both sockets and verify recovery through the original probe. |
| Live RSS and lifetime high water | Emit the same `role`, `stage`, `rssKiB` and `peakKiB` fields at start, partial, stalled and recovered. Read VmRSS and VmHWM from the owned service process. These observations include allocator and store state and have no fixture-specific memory threshold. |
| Single connection retires with eight stalled responses | Run the owner and frontend against separate stores. Hold eight responses on one acknowledged zero-window socket per role. Require server-side transport closure at 45–60 seconds with no client reset or stream credit. Use the existing probe for recovery, then refill all eight slots on a replacement connection and confirm the ninth is refused. |
| Successful reads after both types of recovery | Check FindMissingBlobs, then decode one complete uncompressed BatchReadBlobs message. Check the echoed digest, item status, compressor, exact payload and terminal gRPC status. |

The fixture also tests the wire observer with fragmented frames and in-memory
HTTP/2 connections. Those tests check exact partial-body progress, cancellation
without request EOF, and successful headers with zero response credit.
[Admission unit tests](../native/service/src/incoming.rs) continue to cover
permit ownership and request cancellation. [Delivery expiry tests](../native/service/src/incoming/drain.rs)
cover cloned response data and mixed traffic. Linux CI runs
`transport_pressure` in the service's default Cargo test suite. The
historical driver is available at `4b8ebbf:scripts/native-admission.mjs`.
The earlier [Node measurements](VERIFICATION.md#rust-reapi-service) retain
their original fixture and environment.
