# Native service dependency guard

`check.rs` runs the locked, offline Cargo feature tree for `forge-service`. It fails when the active service graph contains `forge-storage` default or `reference` features, a SQLite-named package (`rusqlite`, `libsqlite3-sys`, or another crate name containing `sqlite`), or a direct normal/build dependency outside the checked package list. It also requires the expected `forge-storage` path dependency to be present. Review and update that list only with an intentional service graph change.

Run the actual graph check from the repository root with the pinned local toolchain environment:

```sh
rustc --edition=2024 native/service/examples/dependency-check/check.rs \
  -o /private/tmp/forge-dependency-check
/private/tmp/forge-dependency-check native/service/Cargo.toml
```

Run its tests from the repository root:

```sh
rustc --edition=2024 --test native/service/examples/dependency-check/check.rs \
  -o /private/tmp/forge-dependency-check-tests
/private/tmp/forge-dependency-check-tests --test-threads=1
```

The harness also invokes real Cargo on temporary path-dependency fixtures. It checks a clean `default-features = false` graph, then rejects re-enabled defaults, an explicit reference feature, and local fixture packages named `rusqlite`, `libsqlite3-sys`, or `sqlite`. A separate graph-oracle case rejects an unreviewed direct dependency. These fixtures need no registry dependencies; Cargo generates their lockfiles offline in temporary directories, removed on test exit.

Both the executable and tests need `cargo` on `PATH`. Use `CARGO_HOME=/private/tmp/forge-cargo`, `RUSTUP_HOME=/private/tmp/forge-rust`, and `PATH=/private/tmp/forge-cargo/bin:$PATH` for the repository graph check. `cargo tree` is run with `--offline --locked`, so it cannot fetch packages or update a lockfile. A cache miss or lockfile mismatch fails the check and must be resolved in the normal dependency-verification environment.

The guard checks the active normal and build dependency feature graph for `x86_64-unknown-linux-gnu`, the current production Linux target, plus the exact direct normal/build package set. Each Cargo invocation is offline and locked, has a 30-second timeout, and caps captured output at 4 MiB. It does not pin transitive package versions or the `forge-storage` graph when built as its own package. Keep the direct package set current through a reviewed change whenever production dependencies intentionally change.
