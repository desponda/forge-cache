# Repository tooling

Use Rust for new native verification and for tooling that exercises storage behavior or platform-specific process controls. Keep developer entrypoints in Cargo examples or integration tests. Use separate modules for fixture setup, process control and assertions where those responsibilities differ. Examples stay outside the production binary and container. Preserve the existing Node reference and its tests, including the JavaScript protocol clients that currently exercise the service. Keep shell and PowerShell for platform launch and environment setup. Avoid adding Python or JavaScript ports as an intermediate migration step.

## Docker build context

Run from the repository root on Linux with Git and the locked Rust dependencies already cached. Cargo discovers the example without a manifest change. The service crate uses the Linux-only segment module, so these Cargo commands require a Linux host to execute the example.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify
cargo run --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify -- context --check-only
cargo run --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify -- context
```

The static check tests the tracked-input allowlist. The full check also validates the two context COPY instructions and final stage COPY in the [Dockerfile](../deploy/Dockerfile). It copies Git-tracked allowlisted regular files into a fresh directory, refuses symlinks, and runs target-filtered Cargo metadata followed by an offline locked check of the service binary. It places Cargo build outputs in the same temporary tree and removes that tree on success or a reported failure. It uses the checkout's current file contents and Git's index for path membership. Run it in a stable checkout.

`--root CHECKOUT` selects a checkout. `--ignore FILE` is available with `--check-only` and accepts a path relative to that checkout or an absolute path. For the full check, `--cargo EXECUTABLE` selects an installed Cargo, `--target TRIPLE` selects an already installed target, and `--timeout SECONDS` sets the deadline for each Cargo invocation. The default is the Linux host target. The target selector also supports an independently built verifier on macOS by requiring an installed same-architecture Linux GNU target. Git has a 30-second deadline, local Rust target probes have 10 seconds each, and Cargo defaults to 1,800 seconds per invocation. Each captured output stream is limited to 16 MiB. Control files are limited to 64 KiB each and copied inputs to 256 MiB total. Timeouts on Linux and macOS signal the child process group. A forced termination of the verifier itself can leave a temporary tree.

The check verifies the reconstructed source and build path. Actual container startup, readiness, persistence and termination require the [image smoke check](IMAGE_SMOKE.md). Keep the [Python baseline and workflow](BUILD_CONTEXT.md) through parity review. A missing local toolchain, target or crate cache fails the Rust check.

The [Rust image contract](../native/service/examples/image-contract/README.md) runs mock-only tests in Linux CI. Its runtime check requires a locally built image and a local Docker socket. The [dependency guard](../native/service/examples/dependency-check/README.md) also runs in CI and checks the service's locked dependency graph without contacting the registry.

## Migration inventory

| Area | Current Python entrypoints and callers | Migration and acceptance |
| --- | --- | --- |
| Docker build context | `scripts/check-service-context.py`, `scripts/check-build-context.py`, `scripts/test-build-context.py`. Called by the Linux verification workflow and the build context and verification guides. | The Rust example is available for side-by-side checks. Compare the tracked input count, target selection and refusal cases before switching CI and removing the original entrypoints. |
| Local image runtime | `scripts/check-service-image.py`. The workflow runs its offline self-test. Image smoke and verification guides document runtime and fixture commands. `scripts/check-image.sh` also exercises a local image through Docker directly. | Keep this separate from the offline context check. Verify offline failure cases and an actual cached image, including ID and volume ownership checks, readiness, persistence and bounded shutdown. |
| Helm and owner preflight | `scripts/check-chart.py`, `deploy/helm/check-owner-resources.py`, `deploy/helm/check-owner-storage.py` and `deploy/helm/test_check_owner_resources.py`. PyYAML is used by the Helm checks and preflight. Callers include Linux CI, the chart README, sizing, operations and verification. | Preserve YAML interpretation and validation of rendered objects, quantity boundaries, maintenance transitions and rollback. Keep Helm as the renderer. Resolve parser and operator installation costs before switching the entrypoints. |
| Bazel replay | `test/bazel/check.py`, `test/bazel/rebuild.py`, `test/bazel/test_growth.py` and `test/bazel/test_rebuild.py`. Linux CI runs the replays and Python unit discovery. The Bazel growth, rebuild and verification guides document manual variants. | Preserve independent output and execution-log expectations, topology and failure cases, fresh output bases and the pinned Bazel version. Compare offline fixtures and live cold, warm, edited, outage and recovery runs before switching. |
| Linux smoke payload | `scripts/linux-smoke.sh` embeds Python to generate 5 MiB from a fixed seed for each transport. Linux CI and `npm run smoke:linux` use the launcher. | A Rust fixture can generate the payload while retaining the native smoke path's independence from Node. Confirm identical bytes for both seeds and the same cold, warm and edited assertions. |
| Linux file-size fault | `scripts/native-cluster-pressure.mjs` embeds Python to set `RLIMIT_FSIZE`, ignore `SIGXFSZ` and exec a disposable process. Linux CI and the pressure guide use the fixture. | Use a native fixture for the limit and signal disposition. Verify the exact partial-write refusal and recovery before removing the helper. Preserve the configured-quota case. |
| Benchmarks | `scripts/admit.py` drives durable admissions and `scripts/http_pair.py` drives the paired HTTP comparison. The verification guide records their commands and workload versions. | Preserve seeds, trial order, timings, checks, environment metadata and output schemas. Compare matched runs before switching and retain historical measurements. |

The Python vector attribution in `scripts/native-cluster.mjs` and upstream language references in the protocol schemas describe provenance. They require no runtime migration.

Refresh the inventory with:

```sh
git ls-files '*.py'
git grep -inE 'python|pyyaml|\.py\b' -- . ':!proto'
```

Review changes to callers with the corresponding guide and verify the replacement on the platforms that use it. Leave [production evidence requirements](PRODUCTION.md) attached to their respective workloads.
