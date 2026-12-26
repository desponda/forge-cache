# Forge Cache

Forge Cache is a Rust remote cache for Bazel on Linux. It stores build
outputs in a content-addressable store, reuses unchanged chunks across
files, and can serve hot blobs from a bounded RAM cache on each router.

**Pre-production.** Use a trusted, isolated Linux host. The default build
uses loopback addresses. Independent host failures, sustained storage
pressure and production performance still need qualification. The project
license awaits owner selection. Vendored schemas retain their upstream terms.

## Try it on Linux

From a checkout with Rust 1.89 or newer, a C toolchain and standalone
Bazel 7.6.1, run the disposable trial as an unprivileged user.

```sh
./try-forge
```

Watch six actions run cold, then come back as six remote hits. The trial
stops a storage process and edits an input. Four actions should still hit
and only two should run. It replaces the missing volume, adds storage
while serving and checks all 24 assigned copies after a cold restart.

Want to try a real compiler workload? Run
[`./try-forge --rust-workspace`](docs/FIRST_BUILD.md#build-three-rust-tools).
It takes one owner offline before Bazel compiles and tests three of
Forge's own tools. Check which two actions rerun after an edit, then
watch the returning owner catch up.

## Choose a setup

| Use case | Start here | What to expect |
| --- | --- | --- |
| Cache a project on one machine | [First build](docs/FIRST_BUILD.md#cache-a-build-from-your-project) | One foreground command, a persistent root, three owners and a local action store. Inspect the cache in a browser. |
| Run a persistent team trial | [Run `./team-cache start`](docs/TEAM_CACHE.md#start-from-source) with the required Linux tools | Two router workers share one address. Three etcd voters coordinate writes. Bring an owner back, watch repair and [grow from three to six owners](docs/TEAM_CACHE.md#add-three-owners-without-stopping-the-pool). |
| Protect an installation | [Verify a stopped copy](docs/TEAM_RESTORE.md) and [rehearse an upgrade](docs/TEAM_UPGRADE.md) | Restore to a fresh directory. Check the original assignments and a known build before reopening to users. |
| Run a small single store | [Rust service](#rust-service) or [Kubernetes](#kubernetes) | One process and one volume. No replication or automatic failover. |

The disposable trial uses the local action store. Its
[volume replacement procedure](docs/REPLACE_LIVE.md) only applies to externally managed standard
owners behind that authority. The team kit has a separate catalog.
Run `./team-cache summary` to see capacity, repair debt and replacement
limits. When a team disk is permanently lost, [replace that member and
rebuild its copies](docs/QUORUM_REPLACE.md). The first replacement
requires compatible route readers from then on.

## Understand a build

Compare two Bazel 7 execution logs locally. The report separates remote hits
from local executions, identifies changed input paths and flags missing
evidence. [Collect logs and diagnose a miss](docs/CACHE_DIAGNOSIS.md)

```sh
forge-service explain BEFORE.json AFTER.json
```

- **Find an output.** Paste its SHA-256 into the [cluster dashboard](docs/CLUSTER_DASHBOARD.md)
  to see the owning shard and which members index it. A [scrub](docs/SCRUB.md)
  checks the underlying bytes.
- **Check free space.** The local dashboard has a [capacity view](docs/CLUSTER_DASHBOARD.md#read-capacity).
  The team kit reports [catalog and owner headroom](docs/QUORUM_CAPACITY.md).
  A missing owner leaves capacity unknown. The shared catalog currently
  stops at 65,536 blob receipts, 16,384 actions or 64 MiB of action data.
  [List receipts and results](docs/QUORUM_INVENTORY.md) and
  [retire a specific action](docs/QUORUM_ACTION_RETIRE.md) to regain
  action quota. After growth, [reclaim old copies](docs/QUORUM_RECLAIM.md)
  one owner at a time. In a two-ack team cache, you can also
  [retire unreferenced receipts](docs/QUORUM_TURNOVER.md) at the
  catalog limit. This requires a one-way format upgrade. Selection
  scans the catalog and physical reclamation is separate.
- **Cache hot reads.** A [router RAM budget](docs/ROUTER_RAM.md) covers
  every shard, including new ones. The team kit sets 32 MiB per worker
  with second-hit admission. Verified bytes can outlive a storage outage
  or eviction. Turn RAM caching off if eviction must revoke access immediately.

## Sharded cache on Linux

Choose the [local authority](docs/LOCAL_CLUSTER.md) or [shared catalog](docs/QUORUM.md)
before enrolling any owners. Each shard has three owners. The default
replication policy requires all three acknowledgements. The team kit
explicitly enrolls a two-ack catalog. It can accept new data with one
owner unavailable by recording a durable obligation to repair the third copy.

- A [router pool](docs/QUORUM_POOL.md) keeps the same client address while
  replacing a failed worker. A broken connection must reconnect. Workers
  share a host, and the supervisor remains a single point of failure.
- [Online growth](docs/QUORUM_GROWTH.md) requires a healthy placement
  and no repair backlog. While a new group is pending, writes can require
  all current and destination copies. A second outage can block progress.
- Standard blobs are limited to 16 MiB. The separate [large-object profile](docs/LARGE_CLUSTER.md)
  supports ByteStream uploads through 128 MiB with [different recovery rules](docs/LARGE_REPAIR.md).
  For nested directory outputs, follow the [upgrade procedure](docs/DIRECTORY_OUTPUTS.md)
  before storing the first Tree result.

## Rust service

Start a single store for a local test. Use a shell without inherited
`FORGE_*` settings.

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml --bin forge-service
store=$(mktemp -d) || exit 1
printf 'Store directory %s\n' "$store"
FORGE_INVENTORY_PORT=9093 native/service/target/release/forge-service "$store" 9092
```

Run `bazel build --remote_cache=grpc://127.0.0.1:9092 //...` in a second
terminal from your project. Inspect the [local inventory](docs/decisions/0004-rust-reapi.md#local-inventory)
at [127.0.0.1:9093](http://127.0.0.1:9093/). Leave the dashboard disabled
on shared hosts. The directory is temporary. To test a restart, preserve
it and set `FORGE_REQUIRE_EXISTING_STORE=1` with the same path.

By default the owner refuses new data at capacity. Read the [retention
policy](docs/decisions/0005-offline-eviction.md#opt-in-owner-retention)
before enabling automatic eviction. See [single-owner operations](docs/OPERATIONS.md)
for recovery and [payload ownership](docs/decisions/0005-offline-eviction.md#live-ownership-inspection)
for exclusive space accounting.

### Optional local frontend

A [separate frontend](docs/FRONTEND_RAM.md) can absorb repeated reads and
[combine concurrent requests](docs/RAM_COALESCING.md) for one store.
Only the owner opens its database.

```sh
native/service/target/release/forge-service frontend 9092 9094
```

Use `--remote_cache=grpc://127.0.0.1:9094` for the frontend.

## Kubernetes

The [Helm chart](deploy/helm/forge-cache/README.md) runs one persistent
Rust server with loopback access through kubectl port forwarding.
Set the storage class, capacity, node labels and resource limits in one
values file. Use a fresh volume and release when migrating from SQLite.

## Validate locally

Use Bazel 7.6.1 for the [portable smoke checks](docs/VERIFICATION.md#bazel-smoke).
The HTTP cache is an in-memory fixture for tests. Linux also runs a
separate gRPC smoke against the persistent Rust service.

| Command | Evidence |
| --- | --- |
| `cargo test --locked --manifest-path native/service/Cargo.toml` | Linux REAPI, storage, and recovery checks |
| `cargo run --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify -- context` | Linux reconstruction and isolated compilation of the Docker build inputs using cached dependencies |
| `cargo test --locked --manifest-path native/Cargo.toml --no-default-features --example bazel-http` | Portable HTTP requests, verified action dependencies and exact 5 MiB payload vectors |
| `cargo build --locked --manifest-path native/Cargo.toml --no-default-features --example bazel-http` | Builds the debug fixture required by both Linux smoke commands |
| `bash scripts/linux-smoke.sh --http` | Linux HTTP cold, warm and edited builds after building the fixture |
| `bash scripts/linux-smoke.sh native/service/target/release/forge-service` | Linux gRPC cold, warm and edited builds against the native service |
| `cargo run --locked --manifest-path native/Cargo.toml --no-default-features --example bazel-http -- --bazel BAZEL` | Windows HTTP cold, warm and edited builds through PowerShell 7 |

On Linux with cached Cargo dependencies, build the service and run one
pair of frontend read burst replays.

    cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
      --bin forge-service --example rpc-replay
    service=native/service/target/release/forge-service
    replay=native/service/target/release/examples/rpc-replay
    FORGE_SHARE_READS=0 "$replay" bursts "$service"
    FORGE_SHARE_READS=1 "$replay" bursts "$service"

The [frontend replay guide](docs/VERIFICATION.md#frontend-read-bursts)
describes the paired comparison. The [tooling guide](docs/TOOLING.md)
lists the other Cargo examples and their prerequisites.

GitHub Actions runs verification on Linux and Windows. Pushing a v-prefixed
version tag publishes a source archive and checksum after verification.

## Repository layout

| Directory | Contents |
| --- | --- |
| [native/service/](native/service/) | Rust REAPI server and persistent index |
| [native/](native/) | CDC, storage tests and the portable HTTP smoke fixture |
| [test/](test/) | Bazel replay fixtures |
| [native/service/examples/](native/service/examples/) | Native service benchmark clients and verification tools |
| [scripts/](scripts/) | Linux and Windows Bazel smoke tests |
| [proto/](proto/) | Vendored protocol definitions |
| [docs/](docs/) | Architecture, production requirements and verification guides |

## Engineering guide

- [Release roadmap](docs/ROADMAP.md) · [Production requirements](docs/PRODUCTION.md) · [Goals](docs/GOALS.md) · [Architecture](docs/ARCHITECTURE.md)
- [Verification](docs/VERIFICATION.md) · [Storage write accounting](docs/MEASURING_WRITES.md) · [ARM64 builds](docs/ARM_OWNER.md) · [Chunk mapping](docs/CHUNK_MAPPING.md)
- [Owner lifecycle](docs/OWNER_LIFECYCLE.md) · [Live reconciliation](docs/RECONCILE.md) · [Reclaim historical copies](docs/RECLAIM.md) · [Engineering workflow](AGENTS.md)
