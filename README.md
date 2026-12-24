# Forge Cache

Forge Cache is a remote build cache for Bazel. It reuses build outputs across machines and stores identical chunks only once.

**Pre-production.** The Rust server supports trusted clients on a single host. See the [production requirements](docs/PRODUCTION.md) for open reliability and scaling work. The project license is pending owner selection. Vendored schemas retain their upstream terms.

## Rust service

The [Rust server](docs/decisions/0004-rust-reapi.md) supports a subset of the Remote Execution API over gRPC. On Linux, start it with a fresh, private directory.

    cargo build --locked --release --manifest-path native/service/Cargo.toml
    native/service/target/release/forge-service "$(mktemp -d)" 9092

Use `bazel build --remote_cache=grpc://127.0.0.1:9092 //...` for trusted builds. The Rust server supports batch CAS, ByteStream and ActionCache for file outputs. [Verification](docs/VERIFICATION.md#rust-reapi-service) covers cold builds, remote hits, edited inputs and restart. Blobs are limited to 16 MiB. Directory outputs and the Bazel HTTP cache remain open. Keep the two servers on distinct ports and in separate directories.

By default the owner rejects writes at capacity. For experiments on a disposable cache, set `FORGE_RETENTION=second-chance` or `FORGE_RETENTION=fifo` on the owner. This enables [automatic CAS eviction](docs/decisions/0005-offline-eviction.md#opt-in-owner-retention) and a full startup audit. Previously uploaded blobs without direct action dependencies can disappear. Leave it unset to disable eviction.

To inspect a local store, start the Rust server with `FORGE_INVENTORY_PORT=9093` and open http://127.0.0.1:9093/ on the same host. The read-only dashboard lists CAS digests and action results. [Inventory limits](docs/decisions/0004-rust-reapi.md#local-inventory) describe the snapshot lifetime and storage cost. Optional [ownership queries](docs/decisions/0005-offline-eviction.md#live-ownership-inspection) show which bytes belong exclusively to a blob and require a full audit at startup. Leave the dashboard disabled on shared hosts.

### Optional local frontend

To try separate processes, keep the storage server running on port 9092. Start a frontend from the same build in another terminal.

    native/service/target/release/forge-service frontend 9092 9094

Use `--remote_cache=grpc://127.0.0.1:9094` with Bazel. Multiple frontends can use the same owner. Only the owner opens the data directory. This mode is for trusted loopback clients. The [Helm chart](deploy/helm/forge-cache/README.md) still runs a single combined server.

For workloads with concurrent requests for the same blob, set `FORGE_SHARE_READS=1` on the frontend. It can combine overlapping single-item BatchReadBlobs requests before sending them to storage. It keeps no completed responses. Sharing is off by default. Check the [burst measurements](docs/VERIFICATION.md#sharing-off-and-on-in-the-same-release-build) before enabling it.

### Experimental sharded cache

Use six ordinary owners with separate private directories and no automatic retention. Start the following processes in separate terminals from the same checkout. Replace the sample port numbers consistently if needed.

    native/service/target/release/forge-service "$(mktemp -d)" 9101
    native/service/target/release/forge-service "$(mktemp -d)" 9102
    native/service/target/release/forge-service "$(mktemp -d)" 9103
    native/service/target/release/forge-service "$(mktemp -d)" 9201
    native/service/target/release/forge-service "$(mktemp -d)" 9202
    native/service/target/release/forge-service "$(mktemp -d)" 9203
    ACTION_DIR="$(mktemp -d)"
    native/service/target/release/forge-service cluster "$ACTION_DIR" 9092 9101,9102,9103 9201,9202,9203

Point Bazel at `grpc://127.0.0.1:9092` with `--remote_cache`. Each digest maps to one triple. By default all three owners must acknowledge a write. For [rolling owner restarts](docs/decisions/0009-rolling-restarts.md), set `FORGE_MIRROR_ACKS=2` only on the router. It can accept writes with two healthy acknowledgements while one owner per shard is unavailable. Before a degraded immutable write succeeds, the router persists a missing-replica repair obligation. Its background worker retries until all copies are checked. Rotation distributes verified reads. The router and its local action authority remain single points of failure. Reads can use any verified copy. The router stores action results locally. Start every owner before the first router launch. Keep the original directories and ports across restarts. Existing clusters require [explicit enrollment](docs/VERIFICATION.md#replacing-a-mirror) when upgrading from the port-only format. See [placement and limits](docs/decisions/0007-sharded-mirrors.md) and [failure and repair checks](docs/VERIFICATION.md#sharded-mirrors). To add capacity, [preview and append a weighted triple](docs/VERIFICATION.md#weighted-growth) during a maintenance window. Optionally [prefill the new group](docs/VERIFICATION.md#live-prefill) while serving builds. Final verification and cutover still require downtime. This loopback experiment has one host and one action authority.

## Node reference server

The reference implementation also serves the HTTP cache and inventory dashboard. Use Node.js 24.22.3 or newer in the 24.x line. Run these commands from the checkout.

    npm ci --ignore-scripts
    npm start

Open http://127.0.0.1:9091/ for the inventory. In an existing Bazel workspace run

    bazel build --remote_cache=grpc://127.0.0.1:9092 //...

Keep this on loopback. Any local client can read entries and overwrite action results. Use trusted builds and a separate database per trust boundary. The default live payload budget is 1 GiB. Set `FORGE_MAX_BYTES`, `FORGE_MAX_OBJECTS` (default 65,536) and `FORGE_MAX_PARTS` (default 262,144) before startup. See [bounded storage and verification](docs/BOUNDED.md). Stop the server before removing the database and its sidecars.

## Kubernetes

The [Helm chart](deploy/helm/forge-cache/README.md) runs one native Rust gRPC server on Linux with persistent storage and loopback access through kubectl port forwarding. Set the cache budget, storage class, node labels and container resources in one values file. Use a fresh release and volume when moving from the Node chart.

## Validate locally

| Command | Evidence |
| --- | --- |
| `npm test` | HTTP semantics, integrity, rollback, shared chunk lifetime, inventory and dashboard script |
| `npm run smoke:linux` | Linux with Bazel 7.6.1 on PATH, 5 MiB artifact over both gRPC and HTTP |
| `npm run demo` | Hot library, six cold artifacts, audited inventory and reopen |
| `npm run benchmark -- --ci` | One paired trial. Use `npm run benchmark` for five paired trials |
| `npm run replay` | Seeded CDC example, duplicate upload, reopen, 64 verified reads and DB/WAL checksums |
| `node scripts/smoke.mjs -Bazel C:\tools\bazel.exe` | Windows, PowerShell 7 and Bazel 7.6.1. Runs a real genrule twice with fresh output bases and verifies a remote hit and matching hashes |

The smoke test starts its own ephemeral loopback cache. Its fixture disables Bzlmod and repository downloads. Linux uses distinct seeded inputs per transport and checks an edited input after warm reuse.

GitHub Actions runs tests and replay on Linux and Windows, with both cache transports tested on Linux and HTTP on Windows. Pushing a v-prefixed version tag publishes a source archive and checksum to GitHub Releases after verification. No service is deployed.

## Reference server storage contract

- [`src/http.mjs`](src/http.mjs) handles GET, HEAD and PUT for /cas/{sha256} and /ac/{sha256}. CAS checks the supplied digest before mutation. AC writes replace prior values. Reads require a decodable ActionResult with verified outputs. The dashboard and HTTP cache share port 9091.
- [`src/grpc.mjs`](src/grpc.mjs) implements a subset of REAPI v2 on port 9092. Capabilities, ActionCache, FindMissingBlobs, batch reads/writes and ByteStream use SHA-256 and the default instance. Uploads start at offset zero. Directory action results conservatively miss until output tree verification is available. No partial resume, GetTree, wire-level chunking, remote execution or TLS. Use --remote_cache only.
- [`src/store.mjs`](src/store.mjs) uses a deterministic Gear hash with 16 KiB minimum and 256 KiB maximum chunks, except for the final tail. Each manifest orders SHA-256 chunk references. A SQLite transaction commits the manifest, new payloads, orphan cleanup and inventory revision together.
- Reads reconstruct the object and verify its full digest. They never refresh payloads or persist popularity. HEAD currently pays the same reconstruction cost. SQLite owns physical placement.
- GET /api/inventory returns one consistent snapshot. Logical bytes count every object. Unique bytes count distinct live chunk payloads. Inserted counts cumulative new payload bytes. None of these measures SSD writes. Plain HTTP uploads carry no guaranteed filenames or target labels.
- This single-process reference uses synchronous SQLite, full inventory scans and buffered requests up to 128 MiB. Slow readers, large snapshots and concurrent requests can create memory pressure. Use bounded local workloads.

## First local measurement

On Windows with Node 24.24.0 the seeded replay inserted an 8 MiB blob and a version prefixed with one byte. The second version added 141,529 bytes. The two manifests referenced 100 distinct chunks totaling 8,530,137 bytes for 16,777,217 logical bytes. A repeated upload left the revision at two. Database and WAL file contents matched before and after the read loop.

This synthetic case exercises boundary recovery. It cannot establish NVMe endurance, representative build deduplication or competitive superiority. Use npm run --silent benchmark to compare whole blobs and CDC under pressure.

## Repository layout

| Directory | Contents |
| --- | --- |
| [native/service/](native/service/) | Rust REAPI server and persistent index |
| [src/](src/) | Reference cache server, storage, HTTP and gRPC adapters, inventory dashboard |
| [test/](test/) | Protocol, storage and capacity tests |
| [tools/](tools/) | Demo, inventory audit, replay, benchmarks and capacity planning |
| [scripts/](scripts/) | Linux and Windows Bazel smoke tests |
| [proto/](proto/) | Vendored protocol definitions |
| [docs/](docs/) | Architecture, production requirements and verification guides |

## Engineering guide

Start with [goals and milestones](docs/GOALS.md), [architecture](docs/ARCHITECTURE.md), [verification and benchmarks](docs/VERIFICATION.md) and [agent workflow](AGENTS.md).

See [owner capacity](docs/CAPACITY.md), [live mirror diagnostics](docs/HEALTH.md) and [single-owner Helm operations](docs/OPERATIONS.md) for sizing, inspection and recovery.

After weighted expansion, [preview and reclaim historical manifests](docs/RECLAIM.md) offline.

Enable [bounded frontend RAM caching](docs/FRONTEND_RAM.md) for frequently repeated reads on a single owner. Keep it disabled if owner eviction must immediately revoke access.

Use [live reconciliation](docs/RECONCILE.md) to restore missing immutable copies while the router serves requests.

[Mirror restart handling](docs/decisions/0009-rolling-restarts.md) includes a bounded cooldown for a connected owner that stops responding.

See [single-owner maintenance](docs/OPERATIONS.md) for scale-to-zero upgrades and graceful shutdown, and [local image checks](docs/IMAGE_SMOKE.md) for container verification.

[Cluster workload results](docs/CLUSTER_LOAD.md) include hot and cold reads, growth under traffic and repair lag. [Second-hit RAM admission](docs/RAM_ADMISSION.md) can protect resident objects during cold scans.

Operators can [sample storage headroom](docs/CAPACITY.md), [reserve free space](docs/SPACE.md), [inspect pending repairs](docs/REPAIR_STATUS.md) and [estimate live expansion](docs/ESTIMATE.md).
