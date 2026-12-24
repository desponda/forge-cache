# Parallel replica wave bounds

The proposed `FORGE_CLUSTER_PARALLEL=1` mode overlaps calls to the three owners of one group. The default remains serial. Each router may run one parallel upload wave and one parallel lookup wave at the same time, across all groups combined. A contending request uses the serial path. Each wave returns results in member order so callers can verify the responses and decide whether anything can be acknowledged. The original transport and durability contracts are described in [architecture](ARCHITECTURE.md#static-cluster-mode) and [production requirements](PRODUCTION.md#data-contract).

## Router-wide resource model

| Resource | Common permits | Dedicated parallel permits | Peak per router |
| --- | ---: | ---: | ---: |
| Outbound ByteStream Write request bodies | 4 | 2 for upload waves | 6 |
| Outbound unary calls and retained request bodies | 4 | 2 for lookup waves | 6 |
| Outbound ByteStream Read request bodies | 8 | 0 | 8 |
| Active ByteStream transfer slots | 4 | 0 | 4 |
| Waiting ByteStream transfers | 16 | 0 | 16 |

The first three rows bound 20 charged outbound requests in aggregate, up from 16 in serial mode. They count dispatch reservations, active calls and transport-held request bytes under the same slot. One slot backs one dispatched request. The incoming admission layer separately limits unary requests and ByteStream Read before decoding. The last two rows constrain logical ByteStream work. A cluster write uses one active transfer slot and at most one 16 MiB logical upload buffer. Its owner calls share that allocation, generate frames of at most 64 KiB of payload, and each charge its own outbound body slot. Four transfer slots therefore cover at most 64 MiB of logical upload buffers when all four are writes. That figure excludes framing, copies held by transport, other allocations and work on the owners.

A three-member wave fits within one common permit and two permits dedicated to its transport kind. Reserve capacity before dispatching a parallel wave or fall back to serial before any child starts. Release unused reservations on cancellation. Once a child has dispatched, its result can be ambiguous and a serial fallback could repeat its write. When the wave is occupied or the dedicated permits are still charged to an earlier wave, a serial request can use available common capacity. A full common pool produces local `RESOURCE_EXHAUSTED`. It consumes no peer outage allowance.

At the review base, cluster connection setup creates one frontend's pools and shares their `Arc` handles with all endpoints, while each owner has its own transport connection and retirement tracking. Preserve that sharing for both dedicated pools and wave gates. Allocating either set per shard, owner, handler clone or channel generation invalidates the bounds. The existing body permit is shared by the generated client, request body and all retained DATA slices. The dedicated permit needs the same lifetime. A wave future can finish while one of its request bodies stays open. A gate held only while the wave runs is insufficient to bound retained bodies. See the [frontend transport](../native/service/src/frontend.rs), [owner retirement](../native/service/src/frontend/owner.rs), [body accounting](../native/service/src/incoming/admission.rs) and [transfer admission](../native/service/src/bytestream.rs).

Classify waves by actual transport. ByteStream Write takes an upload-body slot. FindMissingBlobs and QueryWriteStatus take unary slots. BatchUpdateBlobs also takes a unary slot, even though it writes payload. Its serial implementation removes items rejected by an earlier owner before sending to the next owner. Starting all three sub-batches together would change which owners may commit those rejected items. Keep that path serial unless an explicit change accounts for the new partial commits and preserves per-item status and repair obligations. ByteStream Read and action dependency verification that reads payload use the read-body and transfer budgets. They cannot reuse a unary lookup reservation. See the [cluster CAS](../native/service/src/frontend/cluster/cas.rs) and [ByteStream handlers](../native/service/src/frontend/cluster/stream.rs).

## Acknowledgement and cancellation

Strict mode requires three successful, validated results. In two-ack mode a wave may omit one member for an existing cooldown or a transient failure. The base transient classifier accepts `UNAVAILABLE` and `DEADLINE_EXCEEDED`. After the one allowance is used, another missing or failed call fails the wave. Fatal errors, including inconsistent replies and admission exhaustion, must still fail with two other successes. Validate replies before deriving the operation's result. FindMissingBlobs unions missing digests from successful replies. QueryWriteStatus requires durable repair debt if it can confirm only two replicas. A degraded immutable write persists repair debt before returning success.

Cancelled or failed client calls can leave a subset of immutable copies committed. Dropping the wave future should drop its child call futures, while any body or DATA still owned by HTTP/2 retains the corresponding permit. New work can use that slot once the transport drops its last reference. The existing retirement mechanism monitors pending delivery after dispatch, closes the owner channel when a live charge reaches 45 seconds, and checks every three seconds. The replacement channel uses the same pools. It must not redispatch an earlier write. Preserve clean upload EOF and digest verification before forwarding. See [restart policy](decisions/0009-rolling-restarts.md) and [transport verification](VERIFICATION.md#rust-reapi-service).

## Verification on the integrated implementation

Use two or more groups of scripted loopback owners with deterministic barriers. Count dispatched calls by method and member, and separately count charges held by in-flight calls or retained request bodies. A count of handler futures or available wave gates can miss retained DATA.

1. Run with parallel mode disabled and verify at most one call at a time per serial request. In parallel mode hold an upload wave and a lookup wave open on different groups. Send additional requests to both groups and verify serial fallback. Track all groups together and assert the separate 6, 6 and 8 outbound ceilings and 4 active transfer slots. Saturate both shared pools and prove an extra locally refused call produces no new owner dispatch. Check that serial requests cannot consume the dedicated slots.
2. Withhold HTTP/2 request credit, then send early replies or cancel the client after the first DATA frame. Keep the upstream streams alive. Repeat across waves and groups until the dedicated pools are full and assert that a newly released wave gate does not create replacement capacity. Cover cancellation while waiting for transfer admission and while bodies are owned by transport. Reset or retire the stalled connections and verify new calls use recovered slots. Check the exact dispatch count through retirement and reconnection, including zero replay of earlier writes.
3. Test strict and two-ack modes with one and two unavailable members, multiple cooldown hints, and a fatal reply alongside two successes. Count actual calls and omissions. Verify exact bytes directly at the owners. Cancel after one or two commits, before debt insertion, and around the debt commit. Reopen the router and check QueryWriteStatus, durable debt and repair convergence. Acknowledged degraded writes must have two verified copies and a recorded obligation.
4. Repeat with multi-group requests and concurrent repair, which shares common transport resources inside the router. Hold requests across an owner reconnect. Confirm the new channel cannot mint permits or bypass charges on the previous generation. Measure request bytes and RSS separately from slot counts.

## Review status

The source review covers base `83382b8c5916d4d32ceb31d59009c156d2d90e36`, which contains the serial transport. The parallel limits above are acceptance criteria for the integrated change. In particular, the patch must show dedicated permits travelling through the body-accounting path. A successful call count alone cannot establish that bound.

The ARM64 Linux test compile check passed offline with Rust 1.101.0. Eight existing admission, drain and upload-framing unit tests also passed in a disposable ARM64 macOS copy. That copy enabled the segment module and disabled Linux abstract repair-status sockets for compilation. These tests cover the serial permit and DATA lifetimes. They do not exercise the proposed parallel mode or runtime on Linux.

From the repository root with the locked dependencies and ARM64 Linux target cached, run the compile check.

```sh
cargo check --offline --locked --target aarch64-unknown-linux-gnu \
  --manifest-path native/service/Cargo.toml --bin forge-service --tests
```
