# Cargo layout audit

## Decision

Keep the two current Cargo packages and lockfiles for now. A single workspace is mechanically feasible, and a package-selected service graph keeps the reference feature disabled. Consolidating it would change the default command set and target directory used by CI, Docker, and many runbooks. The isolated check also could not complete a Linux build on this macOS host. Make a workspace migration only as one separately verified change that updates the lockfile, target paths, Docker context, CI commands, and documented commands together.

This preserves the current package separation:

- `native/Cargo.toml` is `forge-storage`, whose default `reference` feature enables optional SQLite and `httparse` dependencies.
- `native/service/Cargo.toml` is `forge-service`; its path dependency on `forge-storage` sets `default-features = false`.
- `native/Cargo.lock` and `native/service/Cargo.lock` resolve those package trees independently.

The [dependency graph guard](../native/service/examples/dependency-check/README.md) checks the locked Linux service graph in CI. It requires the reviewed direct normal and build dependencies and rejects active reference and SQLite dependencies.

## Isolated workspace trial

The trial used a temporary archive of commit `2a32053b1cf38e3bcb716a2f401e24430fef9915` under `/private/tmp`. No manifest, lockfile, workflow, Docker input, or source in the repository was changed. The temporary `native/Cargo.toml` received only this workspace stanza:

```toml
[workspace]
members = [".", "service"]
default-members = [".", "service"]
resolver = "3"
```

Commands used the installed toolchain with `CARGO_HOME=/private/tmp/forge-cargo`, `RUSTUP_HOME=/private/tmp/forge-rust`, and `PATH=/private/tmp/forge-cargo/bin:$PATH`:

```sh
git archive 2a32053b1cf38e3bcb716a2f401e24430fef9915 | tar -x -C "$trial"
cargo generate-lockfile --offline --manifest-path "$trial/native/Cargo.toml"
cargo metadata --no-deps --offline --locked --format-version 1 \
  --manifest-path "$trial/native/Cargo.toml"
cargo tree --offline --locked --manifest-path "$trial/native/Cargo.toml" \
  --edges features -p forge-service
cargo check --offline --locked --manifest-path "$trial/native/service/Cargo.toml" \
  --bin forge-service
```

The offline lockfile generation succeeded and resolved 140 packages into the workspace root lockfile. Cargo metadata reported both packages as workspace members and selected both as default members. The service-only feature tree showed `forge-storage` with its `sha2` dependency and no `reference` feature or `rusqlite` edge. This supports package-specific service builds such as `cargo check -p forge-service`; it does not establish that workspace-wide builds exclude reference features.

The service check compiled its cached dependency graph and reached `forge-service`, then failed on this macOS host because `forge_storage::segment` is guarded by `#[cfg(target_os = "linux")]`. No Linux VM result is claimed.

Two offline checks were limited by the configured cache. The original split-lock metadata resolution and the workspace-wide `cargo tree` requested the locked `cc 1.15.0` archive, which is not cached; Cargo refused to fetch it in offline mode. Therefore workspace-wide feature unification and a complete build were not measured in this environment. The successful service-only feature tree is the direct evidence for its isolated package selection.

## Integration costs

### Lock and package selection

A workspace uses `native/Cargo.lock` as the one lockfile. Cargo ignores the nested `native/service/Cargo.lock` for workspace commands. The Docker context currently allowlists `native/service/Cargo.lock` but not `native/Cargo.lock`, so a workspace Docker build would need the allowlist changed to include the root lockfile and stop supplying the obsolete nested one.

The service dependency disables defaults today. Preserve package-targeted service commands and keep the service package outside broad workspace selections when measuring or checking that its graph excludes SQLite and reference code. Commands that select the storage package with defaults intentionally activate `reference`; workspace-wide commands must be reviewed for feature unification before they are used as service gates.

### Target paths

The trial metadata put the unified target directory at `native/target`. Today the service uses `native/service/target`, while the storage package uses `native/target`. CI, Docker installation, test fixtures, and runbooks contain many literal `native/service/target/{debug,release}` paths. A workspace migration must either update those consumers to the new path or consistently set a target directory that preserves the service path. Keeping both conventions without an explicit Cargo target-dir policy would make successful build commands produce binaries at paths the following step cannot find.

### CI and container inputs

The Linux workflow currently runs storage verification from `native/` and service verification from `native/service/`. It also builds examples and then runs binary fixtures from `native/service/target`. With a workspace, make package selection explicit in both working directories, confirm each locked command uses the unified root lock, and verify which packages are selected by default. The Windows job does not run Cargo today.

`deploy/Dockerfile` copies the `native/` tree and `proto/`, builds the service by manifest path, and installs from `native/service/target/release/forge-service`. With a workspace, Cargo would put the output in the workspace target directory unless configured otherwise. The Dockerfile install path and `.dockerignore` lockfile allowlist are therefore required migration changes, even though source compilation inputs remain the same.

### Scope for a future migration

The migration needs one reviewed change that:

1. Adds the workspace membership and resolver, then generates and reviews the combined lockfile with the pinned Rust toolchain.
2. Verifies `cargo tree --locked -p forge-service --edges features` has no `reference` or SQLite edges, and separately verifies the intended storage reference target.
3. Runs locked package-specific tests, clippy, binaries, examples, native CLI fixtures, and the clean Linux build-context check.
4. Updates CI package selection and binary paths, Docker lockfile inputs and artifact installation paths, and every documented service binary path affected by the chosen target directory.
5. Runs the service build on Linux because its segment module is Linux-only, then confirms the existing production gates on the exact reviewed commit.

Until those checks pass, the split layout is the verified behavior and both existing lockfiles remain authoritative for their current package entry points.
