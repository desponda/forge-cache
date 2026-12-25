# Forge Cache

Forge Cache is a remote build cache for Bazel. It reuses build outputs across machines and stores identical chunks only once.

**Pre-production.** The Rust server supports trusted clients on a single host. See the [production requirements](docs/PRODUCTION.md) for open reliability and scaling work. The project license is pending owner selection. Vendored schemas retain their upstream terms.

## Rust service

The [Rust server](docs/decisions/0004-rust-reapi.md) supports a subset of the Remote Execution API over gRPC. On Linux with Rust 1.89 or newer, start it with a fresh, private directory.

    cargo build --locked --release --manifest-path native/service/Cargo.toml
    store=$(mktemp -d) || exit 1
    printf 'Store directory: %s\n' "$store"
    native/service/target/release/forge-service "$store" 9092

This directory is temporary. To check a restart, keep the directory and
use the same path with `FORGE_REQUIRE_EXISTING_STORE=1`. For a controlled
remote hit, run the [Bazel 7.6.1 smoke test](docs/VERIFICATION.md#bazel-smoke).
It uses separate output bases and compares the recovered output bytes.

On Linux ARM64 the digest library selects CPU acceleration at runtime.
Cross builds need a target assembler and archiver. See the [build notes and
owner measurements](docs/ARM_OWNER.md).

Use `bazel build --remote_cache=grpc://127.0.0.1:9092 //...` for trusted builds. The Rust server supports batch CAS, ByteStream and ActionCache for file outputs. [Verification](docs/VERIFICATION.md#rust-reapi-service) covers cold builds, remote hits, edited inputs and restart. Blobs are limited to 16 MiB. Directory outputs and a persistent Bazel HTTP cache remain open.

By default the owner rejects writes at capacity. For experiments on a disposable cache, set `FORGE_RETENTION=second-chance` or `FORGE_RETENTION=fifo` on the owner. This enables [automatic CAS eviction](docs/decisions/0005-offline-eviction.md#opt-in-owner-retention) and a full startup audit. Previously uploaded blobs without direct action dependencies can disappear. Leave it unset to disable eviction.

To inspect a local store, start the Rust server with `FORGE_INVENTORY_PORT=9093` and open http://127.0.0.1:9093/ on the same host. The read-only dashboard lists CAS digests and action results. [Inventory limits](docs/decisions/0004-rust-reapi.md#local-inventory) describe the snapshot lifetime and storage cost. Optional [ownership queries](docs/decisions/0005-offline-eviction.md#live-ownership-inspection) show which bytes belong exclusively to a blob and require a full audit at startup. Leave the dashboard disabled on shared hosts.

For a direct protocol experiment, the [chunk mapping guide](docs/CHUNK_MAPPING.md)
shows how to retrieve and register REAPI 2.13 mappings for blobs up to
16 MiB on a separate opt-in owner volume. The guide uses a synthetic client
and verifies both complete blobs after strict reopen.

### Optional local frontend

To try separate processes, keep the storage server running on port 9092. Start a frontend from the same build in another terminal.

    native/service/target/release/forge-service frontend 9092 9094

Use `--remote_cache=grpc://127.0.0.1:9094` with Bazel. Multiple frontends can use the same owner. Only the owner opens the data directory. This mode is for trusted loopback clients. The [Helm chart](deploy/helm/forge-cache/README.md) still runs a single combined server.

For workloads with concurrent requests for the same blob, set `FORGE_SHARE_READS=1` on the frontend. It can combine overlapping single-item BatchReadBlobs requests before sending them to storage. It keeps no completed responses. Sharing is off by default. Check the [burst measurements](docs/VERIFICATION.md#sharing-off-and-on-in-the-same-release-build) before enabling it.

### Sharded cache on Linux

For an unprivileged foreground router with three supervised owners, see the
[local cluster guide](docs/LOCAL_CLUSTER.md). The
[cluster dashboard guide](docs/CLUSTER_DASHBOARD.md) shows how to browse
placement and owner inventory with three independently started owners.

This configuration runs on one trusted host. Use six ordinary owners with separate private directories and no automatic retention. Set `FORGE_PREFILL_SOURCE=1` on each owner at provisioning to enable [live capacity expansion](docs/LIVE_GROWTH.md). Start the following processes in separate terminals from the same checkout. Replace the sample port numbers consistently if needed.

    native/service/target/release/forge-service "$(mktemp -d)" 9101
    native/service/target/release/forge-service "$(mktemp -d)" 9102
    native/service/target/release/forge-service "$(mktemp -d)" 9103
    native/service/target/release/forge-service "$(mktemp -d)" 9201
    native/service/target/release/forge-service "$(mktemp -d)" 9202
    native/service/target/release/forge-service "$(mktemp -d)" 9203
    ACTION_DIR="$(mktemp -d)"
    native/service/target/release/forge-service cluster "$ACTION_DIR" 9092 9101,9102,9103 9201,9202,9203

Point Bazel at `grpc://127.0.0.1:9092` with `--remote_cache`. Each digest maps to one triple. To reuse hot data across the entire cluster, enable the [router RAM cache](docs/ROUTER_RAM.md). By default all three owners must acknowledge a write. For [rolling owner restarts](docs/decisions/0009-rolling-restarts.md), set `FORGE_MIRROR_ACKS=2` on the router and any live edges. It can accept writes with two healthy acknowledgements while one owner per shard is unavailable. Before a degraded immutable write succeeds, the router persists a missing-replica repair obligation. Its background worker retries until all copies are checked. Rotation distributes verified reads. The router and its local action authority remain single points of failure. Reads can use any verified copy. The router stores action results locally. Start every owner before the first router launch. Keep the original directories and ports across restarts. Existing clusters require [explicit enrollment](docs/VERIFICATION.md#replacing-a-mirror) when upgrading from the port-only format. See [placement and limits](docs/decisions/0007-sharded-mirrors.md) and [failure and repair checks](docs/VERIFICATION.md#sharded-mirrors). With either acknowledgement setting, the local authority can [append a weighted triple while serving](docs/LIVE_GROWTH.md) when all owners expose pinned inventories, edge repair is disabled and no static edge is attached. In two-copy mode a destination outage can cancel expansion so writes continue on the original group. The same frontend connection can stay open during cutover. [Offline expansion](docs/VERIFICATION.md#weighted-growth) and [live prefill](docs/VERIFICATION.md#live-prefill) remain available for maintenance workflows.

The [Bazel growth replay](docs/BAZEL_GROWTH.md) checks that a six-owner
cluster can add three owners, serve warm builds with one new owner down
and repair the edited outputs before a full restart.

For multiple writing routers on Linux, the [shared catalog](docs/QUORUM.md) uses three etcd voters. The default requires three owner acknowledgements. To continue accepting writes through one owner outage, enroll a new catalog with `FORGE_MIRROR_ACKS=2` and use the same setting on every participant. A degraded write publishes its receipt and repair ticket together. Routers resume outstanding work after restart. [Adding a group while serving](docs/QUORUM_GROWTH.md) requires an empty repair queue and full replication while the change is pending. See the [combined outage drill](test/guest/quorum-growth/vm/OUTAGE.md) for the conditions tested and the remaining limits.

Use [owner health](docs/QUORUM_HEALTH.md) to check active and incoming
shards. The [local router failover drill](docs/QUORUM_DRILL.md) tests a
client reconnect between requests and after an interrupted read.

For separate read endpoints during expansion, use [live cluster edges](docs/EDGE.md#live-edges). Existing edges can read verified blobs while the authority restarts. Writes and action results still require that authority.

## Kubernetes

The [Helm chart](deploy/helm/forge-cache/README.md) runs one native Rust gRPC server on Linux with persistent storage and loopback access through kubectl port forwarding. Set the cache budget, storage class, node labels and container resources in one values file. Use a fresh release and volume when moving from a historical SQLite cache.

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

## Historical Node reference measurement

On Windows with Node 24.24.0 the seeded replay inserted an 8 MiB blob and a version prefixed with one byte. The second version added 141,529 bytes. The two manifests referenced 100 distinct chunks totaling 8,530,137 bytes for 16,777,217 logical bytes. A repeated upload left the revision at two. Database and WAL file contents matched before and after the read loop.

This synthetic case exercises boundary recovery. It cannot establish NVMe endurance, representative build deduplication or competitive superiority. The [historical benchmark guide](docs/BOUNDED.md) identifies the source revision for reproduction.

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

Start with [goals and milestones](docs/GOALS.md), [architecture](docs/ARCHITECTURE.md), [verification and benchmarks](docs/VERIFICATION.md) and [agent workflow](AGENTS.md).

See [owner capacity](docs/CAPACITY.md), [live mirror diagnostics](docs/HEALTH.md) and [single-owner Helm operations](docs/OPERATIONS.md) for sizing, inspection and recovery.

After weighted expansion, [preview and reclaim historical manifests](docs/RECLAIM.md) offline.

For repeated reads, set `FORGE_FRONTEND_RAM_BYTES=67108864` on each [cluster router](docs/ROUTER_RAM.md) or [single-upstream frontend](docs/FRONTEND_RAM.md). A router shares one budget across **all shards** for batch, full and ranged reads. Verified bytes can outlive an owner restart or eviction. Leave caching off wherever eviction must immediately revoke access.

Use [live reconciliation](docs/RECONCILE.md) to restore missing immutable copies while the router serves requests.

[Mirror restart handling](docs/decisions/0009-rolling-restarts.md) includes a bounded cooldown for a connected owner that stops responding.

See [single-owner maintenance](docs/OPERATIONS.md) for scale-to-zero upgrades and graceful shutdown, and [local image checks](docs/IMAGE_SMOKE.md) for container verification.

[Cluster workload results](docs/CLUSTER_LOAD.md) include hot and cold reads, growth under traffic and repair lag. [Second-hit RAM admission](docs/RAM_ADMISSION.md) can protect resident objects during cold scans.

Operators can [sample storage headroom](docs/CAPACITY.md), [reserve free space](docs/SPACE.md), [inspect pending repairs](docs/REPAIR_STATUS.md) and [estimate live expansion](docs/ESTIMATE.md).
