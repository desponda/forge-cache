# Linux development container

Open the repository in a Dev Container on x86-64 or ARM64. The image uses
the same Rust toolchain as the service image, with Clippy and rustfmt.
It includes Bazel 7.6.1, Helm 3.18.6, Python 3 with PyYAML, Git, and the
native build tools. The workspace user has a private Cargo cache. The
image build fetches the system tools. Workspace creation has no
dependency-install hook.

Populate the cache once from the repository root with registry access,
or provide an existing cache for offline work.

```sh
cargo fetch --locked --manifest-path native/Cargo.toml
cargo fetch --locked --manifest-path native/service/Cargo.toml
```

Run the [Linux verification commands](../docs/VERIFICATION.md#operator-checks),
[Bazel smoke](../docs/VERIFICATION.md#bazel-smoke), and
[offline Helm checks](../docs/SIZING.md#offline-verification) inside the
container. The [static Docker context check](../docs/BUILD_CONTEXT.md#tracked-input-allowlist)
and [image self-test](../docs/IMAGE_SMOKE.md#commands) also run offline.
Live image smoke and the persistent guest and catalog drills use the
separate environments described in their guides.
