# Rust-only native gRPC contract

Run from the repository root on Linux with the pinned Rust dependencies available to Cargo:

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --test wire_contract
```

Cargo builds the native `forge-service` executable and passes its path to the integration test. The fixture starts it on an ephemeral IPv4 loopback port with a private temporary store and a cleared environment. The test uses the Rust toolchain and Cargo dependencies. Node, Python and Bazel are unnecessary.

The fixture uses Tonic for HTTP/2 framing and status trailers. It sends hand-encoded protobuf requests to literal RPC paths and reads responses through minimal independently declared message fields or exact byte vectors. Fixed SHA-256 values describe the synthetic payloads. The batch test checks ordered mixed outcomes, digest and length errors, unsupported request settings, the batch byte limit, an implicit empty object and admission at an exact object limit. The stream and action test checks a rejected write offset, successful split upload, committed status, range and EOF responses, dependency checks and preservation of the earlier action after a rejected replacement. After reopening with a damaged synthetic payload, it requires both a range read and its dependent action lookup to fail with `DATA_LOSS`.

The interrupted-upload test closes an unfinished body and sends an extra frame after `finish_write`. It then holds four uploads open, including a full `finish_write` message without clean EOF, and requires a separate read to hit the transfer limit before resetting the uploads. A separate idle upload reaches its gRPC deadline. The fixture checks that no rejected upload is published, including across process restart, and that a retry at a nonzero offset is rejected. A replay from zero earns a committed acknowledgement and returns exact bytes after another restart.

The idle-read test uses an HTTP/2 connection with zero receive credit per stream. It holds four responses without reading their bodies and checks that a fifth read encounters transfer backpressure. Cancelling the idle streams must free all four slots promptly. A second set remains open past the owner's 30-second body deadline. Four replacement reads must obtain headers while the old bodies remain unconsumed. A final range read verifies exact bytes and clean EOF. This test takes at least 31 seconds.

Startup, RPCs and child reaping have separate deadlines. The [shared process harness](RUST_PROCESS_HARNESS.md) retains the disposable store directory through reaping and captures bounded diagnostic output. All payloads and fault injections stay in those stores. The fixture covers a focused subset of the executable's direct-owner wire contract. For the wider protocol and recovery suite, see [Rust REAPI verification](VERIFICATION.md#rust-reapi-service).
