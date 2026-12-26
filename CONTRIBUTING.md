# Contributing to Kiln

<a name="contributing-to-forge-cache"></a>

Small fixes, clearer instructions, and reproducible regression tests are
welcome. Start with one observable behavior. Check the
[roadmap](docs/ROADMAP.md) and existing issues and pull requests before
starting a larger change. The [architecture](docs/ARCHITECTURE.md) shows
where storage, protocol handling, and routing meet.

## Start with a small check

Use Git, stable Rust 1.89 or newer, and a linker for your host. Run these
commands from the repository root. The portable capacity example is a
small first check, and the repository checker validates docs, command
examples, and configuration.

```sh
cargo test --locked --manifest-path native/Cargo.toml --no-default-features --example capacity
cargo run --locked --manifest-path native/Cargo.toml --no-default-features --example repo-checks
```

For service work, use Linux with a C toolchain and a writable local
scratch directory. Build just the service first.

```sh
cargo build --locked --manifest-path native/service/Cargo.toml --bin forge-service
```

Add `--offline` once the locked dependencies are cached. To exercise a
real build, follow the [disposable Bazel trial](docs/FIRST_BUILD.md#try-kiln)
with standalone Bazel 7.6.1. The [tooling guide](docs/TOOLING.md) lists
the additional tools needed for specific tests.

## Reproduce and verify

- For a bug, record the revision, platform, exact command and configuration,
  expected behavior, and observed failure. A small synthetic reproducer
  is enough to get started. Keep credentials, private build logs, and real
  cache contents out of reports.
- Show the regression on the old code when feasible. For new behavior,
  write down what should happen before implementing it. Use the smallest
  relevant test in the [verification guide](docs/VERIFICATION.md). For
  storage or replication changes, check exact bytes and acknowledged
  writes after the relevant failure and reopen. Use disposable stores.
- For performance changes, compare the same workload and settings against
  a named baseline revision. Report refusals and latency alongside
  throughput, memory or write amplification. Describe the topology and
  hardware for scaling results. Identify which limits the test exercised.
- Keep the change focused. Format changed Rust files and update affected
  commands, limits, or recovery instructions. In the PR, include the
  commands you ran, their results, and what remains unverified.

The [verification workflow](.github/workflows/verify.yml) runs Linux
and Windows checks. Both must pass on the reviewed revision before
merge. The separate [production gates](docs/PRODUCTION.md#evidence-required-before-release)
cover integrity, bounded resources, storage cost, recovery, and scaling
across independent hosts. Scope claims to the tested deployment.
