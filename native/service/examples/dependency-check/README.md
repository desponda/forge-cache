# Native service dependency guard

`dependency-check` runs the locked, offline Cargo feature tree for `forge-service`. It fails when the active service graph contains `forge-storage` default or `reference` features or a package name containing `sqlite`. The direct normal and build dependency sets must each match their reviewed lists, and the normal `forge-storage` edge must resolve to the canonical `native/Cargo.toml` beside the service package.

Run the graph check and its tests from the repository root on Linux with the locked dependencies cached.

```sh
cargo run --offline --locked --manifest-path native/service/Cargo.toml --example dependency-check -- native/service/Cargo.toml
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example dependency-check
```

The harness also invokes real Cargo on temporary path-dependency fixtures. It checks a clean `default-features = false` graph, then rejects re-enabled defaults, an explicit reference feature, and local fixture packages named `rusqlite`, `libsqlite3-sys`, or `sqlite`. A separate graph-oracle case rejects an unreviewed direct dependency. These fixtures need no registry dependencies; Cargo generates their lockfiles offline in temporary directories, removed on test exit.

Linux CI runs the fixtures and checks the committed graph. Both commands need `cargo` on `PATH`. The offline, locked tree check fails on a cache miss or lockfile mismatch.

The guard checks the active normal and build dependency feature graph for `x86_64-unknown-linux-gnu`, the current production Linux target. Each Cargo invocation is offline and locked, with a 30-second command and capture deadline and a 4 MiB limit per output stream. Linux and macOS terminate the command group on failure, including descendants that retain the capture pipes. Keep the direct package sets current through a reviewed change whenever production dependencies intentionally change.
