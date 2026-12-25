# Offline Docker build context check

## Tracked input allowlist

Run the standalone `service-context` example from the repository root with
Git and locked Rust dependencies cached.

```sh
cargo test --offline --locked --manifest-path native/Cargo.toml \
  --no-default-features --example service-context
cargo run --offline --locked --manifest-path native/Cargo.toml \
  --no-default-features --example service-context
```

The checker reads Git's NUL-delimited tracked paths. It requires the tracked
manifests, lockfile, service entrypoints, UI files, and protocol roots.
The cluster dashboard stylesheet is embedded at compile time and needed
even when the listener is disabled. The allowlist includes that file by
its exact path alongside the Rust sources.
It also checks every tracked path under `native/src/segment/`,
`native/service/src/`, `native/service/protocol/`, and `proto/`.

`--root CHECKOUT` defaults to the current directory. `--ignore FILE`
defaults to `deploy/Dockerfile.dockerignore`. A relative ignore path is
resolved from the selected checkout. The supported rules use `*` and `?`
within a path segment, `**` across segments, and leading `!` to include a
path. A slash written after `**` is required. The last rule that matches
the whole path or an ancestor wins. Empty lines and comments are skipped.
The fixtures check sorted reports, path and ancestor precedence, invalid
patterns, and the required inputs reported for an empty index.

Exit status 1 reports missing or excluded inputs under separate headings.
Invalid options, unreadable files, unsupported patterns, and Git failures
return status 2. The ignore file is capped at 64 KiB, Git has a 30-second
deadline, and each captured Git stream is limited to 16 MiB. Empty ignore
rules permit every tracked input. Run from a stable checkout.

## Isolated service build

`forge-verify context` reconstructs the inputs consumed by the
[Dockerfile](../deploy/Dockerfile) in a temporary directory. It uses Git's
index for path membership and copies current checkout files allowed by
[the Docker ignore file](../deploy/Dockerfile.dockerignore).

The full check validates the two context copies `native/` and `proto/`
before the build and the binary copy into the final stage. It refuses
symlinked inputs, changed copy paths, `ADD`, and unsupported `COPY`
options. Run from the repository root on Linux with Git, the Rust toolchain,
and both locked Cargo caches available locally.

```sh
export CARGO_BUILD_JOBS=1
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify context::tests
cargo run --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify -- context
```

The verifier runs target-filtered `cargo metadata --offline --locked` and then `cargo check --offline --locked --bin forge-service` inside the reconstructed tree. The compile runs `native/service/build.rs`, resolves the migration schema and imported protocol files, and checks the Rust module graph and embedded UI assets. The temporary tree also holds Cargo's target and build output and is removed on success or a reported failure.

Pass `--check-only` to `forge-verify context` for its tracked-input check.
Pass `--target TRIPLE` to the full check to select an installed Rust target.
The default uses a Linux host target directly. An independently built
verifier on macOS selects a same-architecture `*-unknown-linux-gnu` target
when one is installed. Missing cached dependencies, a missing target, or a
missing required input fails the check.

See [tooling limits](TOOLING.md#docker-build-context) for subprocess
deadlines and scratch bounds. Use the [image smoke check](IMAGE_SMOKE.md)
to verify a locally built image.
