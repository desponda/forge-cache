# Local service image contract

This example ports the local image smoke contract to Rust. It inspects an image already present in a local Docker daemon, pins the result to its immutable image ID, and checks the runtime under a disposable labelled volume. It does not build, pull, publish, or deploy an image.

Run the offline mock-only tests from the repository root. Linux CI runs the same suite.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example image-contract
```

On a Linux host with a local Unix-socket Docker context, run the contract against a locally built image:

```sh
cargo run --offline --locked --manifest-path native/service/Cargo.toml --example image-contract -- forge-cache-image-smoke:local
```

The harness checks the supported `forge-service /data 9092` image command, nonroot process, read-only root filesystem, `--network=none`, a synthetic marker across restart, and a successful stop before its configured timeout. All Docker calls have deadlines and bounded captured output. Cleanup uses a full immutable container ID. If creation fails to return one, the harness inspects the generated name and verifies its unique ownership label before using the inspected ID. Cleanup also rechecks the volume label before deletion. A cleanup failure fails the contract and preserves any earlier runtime error. The tests inject the Docker interface and never invoke the Docker CLI.

This check verifies one small marker and one image. It does not prove in-flight RPC draining, filesystem fault recovery, broad image compatibility, or production rollout safety. The existing Python check and its CI reference remain authoritative until parity is measured and separately integrated.
