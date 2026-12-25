# Repository tooling

Use Cargo examples and integration tests for native verification and replay. Keep fixture setup, process control and assertions in separate modules where those responsibilities differ. Examples stay outside the production binary and container. Native fixtures and load drivers require no Node or npm setup. The dashboard still serves its static browser assets. Reproduce the SQLite reference and JavaScript client measurements from the historical revisions pinned in their guides. Keep shell and PowerShell for platform launch and environment setup.

## Host requirements

Use Git, a current stable Rust toolchain and cached locked dependencies for offline checks. Both Rust manifests declare a 1.89 minimum. Use the linker for the selected target. The native service and its live replays require Linux, IPv4 loopback and a writable local scratch filesystem. Admission resource sampling uses Linux procfs.

The remaining tools depend on the task. Live Rust Bazel replays use Linux and
an installed standalone Bazel 7.6.1 binary. Offline Bazel evidence tests use
Cargo and cached dependencies. Helm chart checks use Helm 3 on `PATH` and
a Unix shell for the rendered restore guard. Live image checks use Docker on a Unix host. The Windows smoke launcher uses
PowerShell. Local catalog recovery drills need etcd and etcdctl, and device or
syscall measurements use the tools named in their respective guides.
[Verification commands](VERIFICATION.md)

## Offline Helm checks

From the repository root, populate the locked Cargo cache on a host with
dependency access before running the Helm checks offline. The Rust example
belongs to the portable storage crate.

```sh
cargo fetch --locked --manifest-path native/Cargo.toml
```

Use `helm-check resources` to inspect a rendered manifest, `helm-check storage`
to compare current and target manifests, and `helm-check chart` to run the
offline lint, render, storage transition, and restore guard checks. See the
[sizing examples](SIZING.md#check-a-rendered-candidate),
[rollout preflight](OPERATIONS.md#preflight-both-revisions), and
[chart verification commands](../deploy/helm/forge-cache/README.md#offline-checks).

## Repository and native acceptance checks

Run the portable repository checker and the Linux binary-driven fixtures from
[Operator checks](VERIFICATION.md#operator-checks). The storage crate declares
`regex` and `serde_json` as development dependencies for the portable checker.
The runtime fixtures use the service crate's existing protocol stack and the
test-only process supervisor. Use the two locked Cargo caches before switching
to offline mode.

## Docker build context

Run the [standalone tracked-input check](BUILD_CONTEXT.md#tracked-input-allowlist)
from the repository root with Git and the storage crate's locked dependencies
cached.

```sh
cargo run --offline --locked --manifest-path native/Cargo.toml --no-default-features --example service-context
```

Run the context reconstruction from the repository root on Linux with Git and
both locked Cargo caches. The service crate uses the Linux-only segment module.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify
cargo run --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify -- context --check-only
cargo run --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify -- context
```

The full check validates the two context COPY instructions and final stage COPY in the [Dockerfile](../deploy/Dockerfile). It copies Git-tracked allowlisted regular files into a fresh directory, refuses symlinks, and runs target-filtered Cargo metadata followed by an offline locked check of the service binary. It places Cargo build outputs in the same temporary tree and removes that tree on success or a reported failure. It uses the checkout's current file contents and Git's index for path membership. Run it in a stable checkout.

`--root CHECKOUT` selects a checkout. `--ignore FILE` is available with `--check-only` and accepts a path relative to that checkout or an absolute path. For the full check, `--cargo EXECUTABLE` selects an installed Cargo, `--target TRIPLE` selects an already installed target, and `--timeout SECONDS` sets the deadline for each Cargo invocation. The default is the Linux host target. The target selector also supports an independently built verifier on macOS by requiring an installed same-architecture Linux GNU target. Git has a 30-second deadline, local Rust target probes have 10 seconds each, and Cargo defaults to 1,800 seconds per invocation. Each captured output stream is limited to 16 MiB. Control files are limited to 64 KiB each and copied inputs to 256 MiB total. Timeouts on Linux and macOS signal the child process group. A forced termination of the verifier itself can leave a temporary tree.

Linux CI runs the [full build-context check and its Rust fixtures](BUILD_CONTEXT.md). A missing local toolchain, target or crate cache fails the Rust check. Use the [image smoke check](IMAGE_SMOKE.md) for container startup, readiness, persistence and termination.

The [service-image smoke runner](IMAGE_SMOKE.md) has an offline `--self-test`
and a runtime check for a cached image on a local Unix Docker socket. The
service crate's [image contract fixtures](../native/service/examples/image-contract/README.md)
also run mock tests. The [dependency guard](../native/service/examples/dependency-check/README.md)
checks the service's locked dependency graph without contacting the registry.

## Reference retirement

The old server, dashboard copy, and SQLite-specific test and benchmark
drivers remain reproducible from the [historical checkout](BOUNDED.md).
The [portable HTTP fixture](VERIFICATION.md#bazel-smoke) owns the active
HTTP wire and action-dependency tests. The fixed [CDC compatibility
vectors](../native/tests/compatibility.rs) continue to check boundaries
independently of the Rust splitter. Native REAPI, maintenance, retention,
and inventory tests still run against the actual Linux service. SQLite
rollback and file-checksum results stay with the historical server.

| Retired workload assertion | Active Rust evidence |
| --- | --- |
| Seeded prefix edit, duplicate input and exact bytes on reopen | [Physical reuse](PHYSICAL_REUSE.md) checks fixed logical and indexed bytes, ordered manifests and every reopened payload. The [store suite](../native/service/tests/store.rs) checks duplicate admission without adding references or payload bytes. |
| Hot reads preserve stored state after reopen | The [store suite](../native/service/tests/store.rs) checks payload bytes, unchanged index contents and the test thread's write syscall counter when procfs exposes it. These checks cover local file and syscall observations. |
| Churn, shared ownership and stale action dependencies | [Retained replay](../native/service/tests/retained_replay.rs) checks an independent inventory and byte ledger through churn and reopen. [Disk reopen](GUEST_DISKS.md#independent-disk-reopen-oracle) checks exact live and absent CAS and action rows. [Retention cost](RETENTION_COST.md) preserves verified admission and reopen outcomes alongside timing. |

The [Rust transport pressure](TRANSPORT_PRESSURE.md) and
[telemetry](TELEMETRY_TESTS.md) targets are active in the Linux service
suite. They cover the retired Node admission, mirror metrics, RAM
metrics and RAM coalescing drivers. The linked traceability tables pin
the historical checks and document the replacement witnesses.
[RAM admission](RAM_ADMISSION_TESTS.md), [capacity and eviction](OWNER_CAPACITY_TESTS.md)
and [durable append faults](DURABLE_FAULTS.md) also run in this suite.
They cover owner restart, interrupted publication, file-size limits and
the consistency of action results after eviction and refill. The direct-owner
and frontend contracts cover the retired Node protocol drivers, including
capabilities, exact data after restart, inventory accounting and zero-window
flow control. [Protocol fixture parity](WIRE_CONTRACT.md#native-protocol-fixture-parity)

The [reclaim and repair process suites](VERIFICATION.md#reclaim-and-repair-contracts)
run in Linux service CI. They check real subprocess failures, durable partial
removals, direct replica reads, repair queue accounting and recovery across shard
groups. The [interrupted reclaim test](RECLAIM_RESUME.md) checks the final
drained stdout after reaping and records both retry paths as JSON.

Linux service tests also cover [scrub](SCRUB.md), [reconciliation](RECONCILE.md), the [outage matrix](MATRIX.md), [write pressure](CLUSTER_PRESSURE.md), [retention](VERIFICATION.md#owner-retention) and a [stalled owner](VERIFICATION.md#stalled-owner). Cargo builds the service under test and prints the successful test output in CI, including the per-policy and pressure summaries.

The Linux `cluster_contract` test covers enrollment, strict and two-ack
mirrors, repair and replacement, stopped growth, prefill and closed
maintenance reports. The weighted-growth fixture preserves the fixed
partition vectors and expected owner copies.
[Run the static cluster tests](VERIFICATION.md#sharded-mirrors).
[Compare assertions with the earlier fixture](../native/service/tests/cluster_contract/README.md).

## Migration inventory

| Area | Current entrypoints and callers | Migration and acceptance |
| --- | --- | --- |
| Docker build context | `service-context` checks the static allowlist. `forge-verify context` reconstructs and compiles the service inputs in Linux CI. [Build context commands](BUILD_CONTEXT.md) | Preserve tracked-input coverage, COPY stage order, installed target selection and isolated offline compilation. |
| Local image runtime | `service-image --self-test` exercises the mocked Docker sequence. `service-image IMAGE` checks a locally built image. `scripts/check-image.sh` supplies additional image checks used by the chart quick start. [Image smoke commands](IMAGE_SMOKE.md) | Keep offline negative fixtures and exercise an actual cached image, including ID and volume ownership, readiness, restart persistence, and bounded shutdown. |
| Helm and owner preflight | The Rust `helm-check` example provides `chart`, `resources`, and `storage`. The offline renderer is Helm 3. [Helm setup and examples](#offline-helm-checks) | Preserve YAML interpretation and validation of rendered objects, exact quantity boundaries, maintenance transitions, rollback, and store-file refusal. |
| Bazel replay | [`bazel-evidence run`](../native/service/examples/bazel-evidence/README.md#live-replay) runs the single-owner, cluster, rolling restart, weighted growth and rebuild scenarios. Its Cargo example tests run the offline fixtures. | Keep independent output and execution-log expectations, topology and failure cases, fresh output bases and the pinned Bazel version. |
| Bazel smoke | `native/examples/bazel-http`, `scripts/linux-smoke.sh` and `scripts/bazel-smoke.ps1`. The verification workflow runs Linux HTTP, Linux REAPI gRPC and Windows HTTP. | Rust owns both 5 MiB payload vectors and the test HTTP cache. Keep cold, warm and edited evidence, including digest-checked outputs and the Windows AC upload and read. |
| Linux file-size fault | The [Rust pressure test](CLUSTER_PRESSURE.md) sets `RLIMIT_FSIZE` and ignores `SIGXFSZ` only in the disposable child process. | Both configured quota and file-size pressure must preserve the verified partial copies, refusal status and recovery. |
| Durable admission and frontend benchmarks | The [paired admission trials](VERIFICATION.md#durable-admissions-over-grpc) use `admission-trial` and its sibling `rpc-replay` example. The [frontend bursts](VERIFICATION.md#frontend-read-bursts) use `rpc-replay bursts`. | Keep the driver revision fixed across both arms. Use the pinned historical checkouts to reproduce Python and Node measurements. |
| Native lifecycle and maintenance workloads | [Allocation, restart, growth, rolling recovery, repair, reconciliation and scrub replays](VERIFICATION.md#workload-suite) run against a separately built release service. | Check workload identity, exact byte or inventory ledgers, failure verdicts and cleanup. Compare timings collected with the same driver. The legacy native clients removed in this migration are available at `98f2367`. |
| Native service protocol and lifecycle clients | The [Rust service tests and examples](VERIFICATION.md#rust-only-verification) run the native protocol, restart and fault fixtures. | Keep exact per-object ledgers, negative paths, outage and reopen evidence, deadlines and resource accounting. |
| Operator startup and health | `forge-verify native-config FORGE_SERVICE` and `forge-verify native-health FORGE_SERVICE` run in Linux CI. See the [operator checks](VERIFICATION.md#operator-checks). | Keep the runtime diagnostics, no-write startup rejections, exact group and owner reports, bounded stalls, and damaged-membership checks. |
| Graceful shutdown | `forge-verify native-shutdown FORGE_SERVICE` runs in Linux CI. See [native shutdown](VERIFICATION.md#native-shutdown). | Preserve admitted upload flow control, GOAWAY, repeated SIGTERM, exact acknowledgement and reopen, and idle frontend and router termination. |
| Maintenance fences and inventory pins | `forge-verify native-maintenance-fences FORGE_SERVICE` runs in Linux CI. Run `forge-verify native-inventory-pins FORGE_SERVICE` for the real 30-second lease and action churn. See [operator checks](VERIFICATION.md#operator-checks). | Preserve action and replica readback after the single winning cutover, the fixed pin deadline, and independent file allocation and charge checks. |
| Owner capacity and growth estimate | Linux CI runs `owner_capacity` in the service test suite. See the [traceability guide](OWNER_CAPACITY_TESTS.md). | Preserve exact capacity ledgers, logical and physical observations, cursor refusal, historical-only paging and verified cutover bytes. |
| Offline action eviction | Linux CI runs `reopen_action_eviction` in the service test suite. See [offline action eviction](OWNER_CAPACITY_TESTS.md#offline-action-eviction). | Preserve live-lock refusal, exact reclaim accounting, shared bytes and selective action invalidation after CAS refill and strict restart. |
| Owner reserve | `forge-verify native-space FORGE_SERVICE` checks owner reserve behavior in Linux CI. See [filesystem reserve](SPACE.md#verification). | Keep both retention modes, exact wire statuses, refusal without writes, and recovery after a failed filesystem query. |
| Repository contracts | `repo-checks` validates Markdown links, active guide commands, fixture paths, and native configuration on macOS and Linux. `forge-verify native-cli FORGE_SERVICE` exercises the local executable. | Keep negative parser fixtures, bounded process lifetimes and byte-for-byte store checks during integration. |
| Capacity planning | [Rust capacity example](../native/examples/capacity.rs), checked in Linux and Windows CI without default features. | The retired Node vectors are preserved alongside checked arithmetic at the integer boundary. Use the [production sizing example](PRODUCTION.md#capacity-planning). |

Refresh the inventory with:

```sh
git ls-files '*.py'
git grep -inE 'python|pyyaml|\.py\b' -- . ':!proto'
```

Review changes to callers with the corresponding guide and verify the replacement on the platforms that use it. Leave [production evidence requirements](PRODUCTION.md) attached to their respective workloads.
