# Offline Docker build context check

`forge-verify context` reconstructs the inputs consumed by the [Dockerfile](../deploy/Dockerfile) in a temporary directory. It uses Git's index for path membership and copies current checkout files allowed by [the Docker ignore file](../deploy/Dockerfile.dockerignore). Run the check from a stable checkout.

The full check validates the two context copies `native/` and `proto/` before the build and the binary copy into the final stage. It refuses symlinked inputs, changed copy paths, `ADD`, and unsupported `COPY` options. Required inputs include the manifests and lockfile, service entrypoints, UI files, and service, REAPI and ByteStream protocol roots.

## Run

Run from the repository root on Linux with Git, the Rust toolchain and both locked Cargo caches available locally. Linux CI runs the Rust fixtures and full isolated check.

```sh
export CARGO_BUILD_JOBS=1
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify context::tests
cargo run --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify -- context
```

The verifier runs target-filtered `cargo metadata --offline --locked` and then `cargo check --offline --locked --bin forge-service` inside the reconstructed tree. The compile runs `native/service/build.rs`, resolves the migration schema and imported protocol files, and checks the Rust module graph and embedded UI assets. The temporary tree also holds Cargo's target and build output and is removed on success or a reported failure.

Pass `--check-only` for the tracked-input allowlist check alone. Pass `--target TRIPLE` to the full check to select an installed Rust target. The default uses a Linux host target directly. An independently built verifier on macOS selects a same-architecture `*-unknown-linux-gnu` target when one is installed. Missing cached dependencies, a missing target or a missing required input fails the check.

See [tooling limits](TOOLING.md#docker-build-context) for subprocess deadlines and scratch bounds. Use the [image smoke check](IMAGE_SMOKE.md) to verify a locally built image.
