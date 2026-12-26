# Kiln documentation

<a name="forge-cache-documentation"></a>

Use Kiln on a trusted, isolated Linux host. The default listeners bind
to loopback. Independent host failures and sustained storage pressure
remain [production qualification gates](PRODUCTION.md). Run commands
from the repository root unless the guide specifies a different directory.

## Choose a guide

[Compare deployment options](CHOOSE_A_CACHE.md) by file size, expected
availability and operational work.

| Task | Start here |
| --- | --- |
| Try Kiln or cache a project | Run `./try-forge` for a disposable Bazel trial, or `./try-forge --rust-workspace` for a compiler workload. Start a [persistent cache](FIRST_BUILD.md#use-a-persistent-cache) to attach your own project and verify hits. |
| Run a persistent team cache | Install the [standard profile](TEAM_CACHE.md#start-from-source) for files through 16 MiB or the [large profile](TEAM_CACHE.md#install-the-large-profile) for files through 128 MiB. Both use a shared catalog and two workers on one loopback endpoint. |
| Inspect builds and storage | [Compare two execution logs](CACHE_DIAGNOSIS.md), [look up a digest](CLUSTER_DASHBOARD.md#look-up-one-cas-digest) on a local cluster, or use [team inventory](QUORUM_INVENTORY.md) and [capacity reports](QUORUM_CAPACITY.md). [Scrub](SCRUB.md) verifies payload bytes separately from inventory. |
| Grow or free space | Follow [local live growth](LIVE_GROWTH.md) or [shared-catalog growth](QUORUM_GROWTH.md). After an append, reclaim historical copies from standard owners through the [local](RECLAIM.md) or [team](QUORUM_RECLAIM.md) procedure. To free catalog quota, [retire actions](QUORUM_ACTION_RETIRE.md) or [retire unreferenced receipts](QUORUM_TURNOVER.md). Receipt turnover requires a one-way catalog format upgrade and physical reclamation is separate. |
| Recover or upgrade | For standard owners, choose [local replacement](REPLACE_LIVE.md) or [team replacement](QUORUM_REPLACE.md). For a planned outage with the standard team profile, see [stopped backup and restore](TEAM_RESTORE.md) and [upgrade and rollback](TEAM_UPGRADE.md). |
| Measure performance | Start with [storage writes](MEASURING_WRITES.md), [ARM64 owner results](ARM_OWNER.md) or the [scale protocol](GUEST_SCALE.md). Match the workload and settings to the recorded revision. |
| Make a change | Start with [Contributing](../CONTRIBUTING.md), the [engineering workflow](../AGENTS.md), the [architecture](ARCHITECTURE.md), and [verification](VERIFICATION.md). See the [tooling guide](TOOLING.md), [goals](GOALS.md) and [release roadmap](ROADMAP.md). |

For the disposable trial, use an unprivileged Linux account with Rust 1.89
or newer, a C toolchain and standalone Bazel 7.6.1.
Use `forge-service explain BEFORE.json AFTER.json` with the service binary
on your PATH to compare remote hits, local executions and changed inputs.
Use `./team-cache summary` on a running team installation for catalog and
owner headroom. A missing owner leaves that group's headroom unknown.

Choose the authority before enrollment. The [local cluster](LOCAL_CLUSTER.md)
uses a local action store, and the [team cache](QUORUM.md) uses a shared
catalog. Each shard has three owners. Strict mirroring requires all three
ACKs. The team kit enrolls with two ACKs and records a durable repair
obligation for the third copy. A failed connection must reconnect, and a
same-host router pool still depends on its supervisor and host. Growth
requires healthy owners and no repair backlog. Writes to moving objects
can need acknowledgements from both triples during an append.
The first standard team replacement requires compatible route readers from then on.

Standard blobs are limited to 16 MiB. For 128 MiB files, choose the
[large local cluster](LARGE_CLUSTER.md) or a fresh
[large team installation](TEAM_CACHE.md#install-the-large-profile).
The team profile requires dedicated owners and a separate catalog.
Use the [installed append](TEAM_CACHE.md#append-a-large-owner-triple)
or [direct quorum](QUORUM_GROWTH.md#large-quorum-append) procedure. Use the space recovery procedures above for standard teams. Follow the
[directory output upgrade procedure](DIRECTORY_OUTPUTS.md) before storing
Tree results.

## Rust service

For a single-store test, use Linux with Rust 1.89 or newer and a C toolchain.
The example uses ports 9092 and 9093 and the default Cargo target directory.
Run it in a shell without inherited `FORGE_*` settings.

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml --bin forge-service
store=$(mktemp -d) || exit 1
printf 'Store directory %s\n' "$store"
FORGE_INVENTORY_PORT=9093 native/service/target/release/forge-service "$store" 9092
```

From your Bazel project in a second terminal, run
`bazel build --remote_cache=grpc://127.0.0.1:9092 //...` or select one
cacheable target. Inspect the [local inventory](decisions/0004-rust-reapi.md#local-inventory)
at [127.0.0.1:9093](http://127.0.0.1:9093/). Leave the dashboard disabled
on shared hosts. For a restart test, keep the temporary directory and set
`FORGE_REQUIRE_EXISTING_STORE=1` when reopening the same path.

One store has no replication or automatic failover. It refuses new data
at capacity by default. See [single-owner operations](OPERATIONS.md),
[optional retention](decisions/0005-offline-eviction.md#opt-in-owner-retention)
and [space accounting](decisions/0005-offline-eviction.md#live-ownership-inspection)
before changing storage policy.

### Optional local frontend

With the owner still listening on 9092, start a separate
[loopback frontend](FRONTEND_RAM.md) from the repository root. Only the
owner opens the store.

```sh
native/service/target/release/forge-service frontend 9092 9094
```

Set Bazel's `--remote_cache=grpc://127.0.0.1:9094` to use it. Enable
[RAM caching](FRONTEND_RAM.md) and [shared fills](RAM_COALESCING.md)
only as needed. Use the [router cache](ROUTER_RAM.md) when each read
must check a quorum receipt. Verified RAM hits can outlive a storage outage
or eviction. Disable RAM caching if eviction must revoke access immediately.

## Kubernetes

The [Helm chart](../deploy/helm/forge-cache/README.md) runs one Linux
pod with persistent storage and a loopback listener reachable by
`kubectl port-forward`. Set the storage class, capacity, node labels,
and resource limits in a values file. Restrict port-forward permissions.
Use a fresh volume and a separate release when migrating from SQLite.

## Validate locally

Use standalone Bazel 7.6.1 for live [smoke checks](VERIFICATION.md#bazel-smoke).
The portable HTTP fixture stores data in memory. Linux also has a gRPC
smoke against the persistent Rust service. Use the default target paths
shown here. With a custom Cargo target directory, set `FORGE_BAZEL_HTTP`
to the fixture executable for both Linux smoke runs and pass the actual
service path for the gRPC run.

| Command | Check |
| --- | --- |
| `cargo test --locked --manifest-path native/service/Cargo.toml` | Linux REAPI, storage, and recovery tests |
| `cargo run --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify -- context` | Linux Docker build inputs and isolated compilation with cached dependencies |
| `cargo test --locked --manifest-path native/Cargo.toml --no-default-features --example bazel-http` | Portable HTTP, action dependency and exact payload tests |
| `cargo build --locked --manifest-path native/Cargo.toml --no-default-features --example bazel-http` | Builds the debug fixture required by both Linux smoke commands |
| `bash scripts/linux-smoke.sh --http` | Linux HTTP cold, warm and edited builds |
| `bash scripts/linux-smoke.sh native/service/target/release/forge-service` | Linux gRPC cold, warm and edited builds using the service built above |
| `cargo run --locked --manifest-path native/Cargo.toml --no-default-features --example bazel-http -- --bazel BAZEL` | Windows HTTP cold, warm and edited builds with PowerShell 7. Replace `BAZEL` with the executable path. |

On Linux with cached dependencies, compare frontend read bursts with the
same service and replay binaries.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example rpc-replay
service=native/service/target/release/forge-service
replay=native/service/target/release/examples/rpc-replay
FORGE_SHARE_READS=0 "$replay" bursts "$service"
FORGE_SHARE_READS=1 "$replay" bursts "$service"
```

See the [paired replay guide](VERIFICATION.md#frontend-read-bursts) and
the [Linux and Windows verification workflow](../.github/workflows/verify.yml).

## Repository layout

| Path | Contents |
| --- | --- |
| [native/](../native/) | Chunking, storage tests, and the portable HTTP fixture |
| [native/service/](../native/service/) | Rust REAPI service and persistent index |
| [native/service/examples/](../native/service/examples/) | Load generators and verification tools |
| [test/](../test/) and [scripts/](../scripts/) | Replay fixtures and smoke launchers |
| [deploy/](../deploy/) | Container image, Helm chart, and team service kit |
| [proto/](../proto/) | Vendored protocol definitions |
| [docs/](./) | Operational guides and engineering evidence |

For storage internals, start with the [owner lifecycle](OWNER_LIFECYCLE.md),
[chunk mapping](CHUNK_MAPPING.md), and [live reconciliation](RECONCILE.md).
