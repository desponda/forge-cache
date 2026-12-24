# Native service dependency guard

`dependency-check` runs the locked, offline Cargo feature tree for `forge-service`. It fails when the active service graph contains `forge-storage` default or `reference` features, a SQLite-named package (`rusqlite`, `libsqlite3-sys`, or another crate name containing `sqlite`), or a direct normal/build dependency outside the checked package list. It also requires the expected `forge-storage` path dependency to be present. Review and update that list only with an intentional service graph change.

Run the graph check and its tests from the repository root on Linux with the locked dependencies cached.

```sh
cargo run --offline --locked --manifest-path native/service/Cargo.toml --example dependency-check -- native/service/Cargo.toml
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example dependency-check
```

The harness also invokes real Cargo on temporary path-dependency fixtures. It checks a clean `default-features = false` graph, then rejects re-enabled defaults, an explicit reference feature, and local fixture packages named `rusqlite`, `libsqlite3-sys`, or `sqlite`. A separate graph-oracle case rejects an unreviewed direct dependency. These fixtures need no registry dependencies; Cargo generates their lockfiles offline in temporary directories, removed on test exit.

Linux CI runs the fixtures and checks the committed graph. Both commands need `cargo` on `PATH`. The offline, locked tree check fails on a cache miss or lockfile mismatch.

The guard checks the active normal and build dependency feature graph for `x86_64-unknown-linux-gnu`, the current production Linux target, plus the exact direct normal/build package set. Each Cargo invocation is offline and locked, has a 30-second timeout, and caps captured output at 4 MiB. It does not pin transitive package versions or the `forge-storage` graph when built as its own package. Keep the direct package set current through a reviewed change whenever production dependencies intentionally change.
