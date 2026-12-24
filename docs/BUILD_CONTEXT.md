# Offline Docker build context check

`check-build-context.py` reconstructs the context consumed by the current `deploy/Dockerfile` in a temporary directory, using only tracked files that `deploy/Dockerfile.dockerignore` allows. It calls the rules in `scripts/check-service-context.py`; the two scripts share the same parser and required-input checks.

The checker accepts the two context copies `native/` and `proto/` and the final build-stage binary copy. It fails if the Dockerfile adds, removes or changes a copy source or destination, uses `ADD`, or adds unsupported `COPY` options. Required inputs include the Rust manifests and lockfile, active service entrypoints, service protocol, UI files and REAPI/ByteStream protocol roots. Cargo compilation checks the remaining Rust module graph and imported proto files from the reconstructed tree.

## Run

The commands use only installed toolchains and local Cargo cache contents. They do not pull a base image or access the network.

```sh
python3 scripts/test-build-context.py -v
python3 scripts/check-service-context.py
CARGO_HOME=/private/tmp/forge-cargo \
RUSTUP_HOME=/private/tmp/forge-rust \
PATH=/private/tmp/forge-cargo/bin:$PATH \
python3 scripts/check-build-context.py
```

The build-context check copies the tracked allowlisted inputs into a fresh temporary tree, runs target-filtered `cargo metadata --offline --locked`, then runs `cargo check --offline --locked --bin forge-service`. The check executes `native/service/build.rs`, resolving the service migration schema and imported REAPI protos, and compiles the Rust module graph including the UI `include_bytes!` files. Cargo’s target directory is inside the temporary tree and is removed afterward.

An optional `--target TRIPLE` selects a Rust target only if `rustup target list --installed` already reports it. The script never installs a target. Without the option it checks a Linux host target directly; on a non-Linux host it selects the same-architecture `*-unknown-linux-gnu` target only when already installed. A missing local crate/index cache, toolchain, target or required input is a failure; the command does not retry online. This verifies the reconstructed Rust build inputs and compile path, not a complete Docker image build or runtime deployment.
