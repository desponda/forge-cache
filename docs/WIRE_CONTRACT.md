# Rust-only native gRPC contract

Run from the repository root on Linux with the pinned Rust dependencies available to Cargo:

```sh
cargo test --locked --manifest-path native/service/Cargo.toml --test wire_contract
```

Cargo builds the native `forge-service` executable and passes its path to the integration test. The fixture starts it on an ephemeral IPv4 loopback port with a private temporary store and a cleared environment. The test uses the Rust toolchain and Cargo dependencies. Node, Python and Bazel are unnecessary.

The fixture uses Tonic for HTTP/2 framing and status trailers. It sends hand-encoded protobuf requests to literal RPC paths and reads responses through minimal independently declared message fields or exact byte vectors. Fixed SHA-256 values describe the synthetic payloads. The batch test checks ordered mixed outcomes, digest and length errors, unsupported request settings, the batch byte limit, an implicit empty object and admission at an exact object limit. The stream and action test checks a rejected write offset, successful split upload, committed status, range and EOF responses, dependency checks and preservation of the earlier action after a rejected replacement. After reopening with a damaged synthetic payload, it requires both a range read and its dependent action lookup to fail with `DATA_LOSS`.

Startup, RPCs and child reaping have separate deadlines. All payloads and fault injections stay in disposable test stores. The fixture covers a focused subset of the executable's direct-owner wire contract. For the wider protocol and recovery suite, see [Rust REAPI verification](VERIFICATION.md#rust-reapi-service).
