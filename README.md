# Kiln

<a name="forge-cache"></a>
<img align="right" width="144" src="docs/assets/kiln.svg" alt="">

[![Verify and release](https://github.com/desponda/forge-cache/actions/workflows/verify.yml/badge.svg?branch=main)](https://github.com/desponda/forge-cache/actions/workflows/verify.yml)
[Quick start](#cache-your-own-project) · [Run the trial](#try-it-on-linux) · [Deployments](#choose-a-deployment) · [Operations](docs/README.md) · [Architecture](docs/ARCHITECTURE.md) · [Contribute](CONTRIBUTING.md)

**Your team already built it.** Kiln is a remote cache for Bazel, written
in Rust. Developers and CI can reuse the same build outputs. Serve hot
files from RAM, keep copies on disk and trace a rebuild back to the inputs
that changed.

Kiln lives in the `forge-cache` repository and uses the existing
`forge-service` and `try-forge` commands.

> [!NOTE]
> **Pre-production.** Use a trusted, isolated Linux host. The default
> listeners bind to loopback. A project license is pending. Vendored
> schemas retain their upstream terms.

## Cache your own project

From the checkout, use an unprivileged Linux account with Cargo,
Rust 1.89 or newer and a native C toolchain. Pick a new cache directory
under an existing parent. The first launch compiles the service with Cargo.

```sh
./try-forge --new-cache "$HOME/forge-cache-data"
```

Wait for `127.0.0.1:19092 inventory=127.0.0.1:<port>`. Keep the launcher
running, then [build one target from your Bazel workspace](docs/FIRST_BUILD.md#cache-a-build-from-your-project).
The check uses Bazel 7.6.1, a fresh output base for each build and uploads
disabled on the second. Check for remote hits with zero local executions
in the build report, compare one output's bytes, then open the inventory
link to confirm that digest is indexed.

To keep using the cache, use the launcher's printed Bazel command with your
target. It explicitly enables reads and uploads at `grpc://127.0.0.1:19092`.
To restart, press Ctrl-C and wait for the launcher to exit. Reopen the same directory
with `./try-forge --resume-cache "$HOME/forge-cache-data"` and
[repeat the upload-disabled check](docs/FIRST_BUILD.md#reopen-and-check-a-remote-hit).

## Try it on Linux

Run the trial from the checkout with standalone Bazel 7.6.1 and the same
native toolchain.

```sh
./try-forge
```

The [disposable trial](docs/VERIFICATION.md#combined-bazel-recovery-trial)
checks six remote hits and zero local executions on the warm build. After
an edit with one owner stopped, four actions hit and two rerun. The final
check verifies the build and all 24 assigned copies after replacement,
expansion and strict reopen on one Linux host. For a compiler workload,
run [`./try-forge --rust-workspace`](docs/FIRST_BUILD.md#build-three-rust-tools).

## Why use Kiln?

<a name="why-use-forge"></a>

- **See what is on disk.** Look up a file by SHA-256 to see its shard and
  which owners index it. The dashboard also shows action digests, router
  RAM and storage headroom. [Dashboard guide](docs/CLUSTER_DASHBOARD.md)
- **Explain a rebuild.** Compare two Bazel execution logs for remote hits
  and local executions. [Select one output by digest](docs/CACHE_DIAGNOSIS.md#explain-a-known-output-digest)
  to see which input digests changed without printing paths or labels.
- **Reuse bytes across edits.** Content-defined chunking lets an owner
  share unchanged regions across outputs, even when their offsets move.
  Ordinary reads leave stored bytes in place.
  [Storage write accounting](docs/MEASURING_WRITES.md)
- **Try a migration on one target.** [Rehearse a rollback](docs/CACHE_MIGRATION.md)
  between two local cache endpoints. Verify the same Bazel actions and
  output bytes with fresh clients before switching a team.
- **Replace a disk without restarting the cache.** With
  [rolling one-copy storage](docs/OWNER_ROTATION.md), keep both frontends
  serving while replacing a lost disk. In a
  [Bazel trial](docs/VERIFICATION.md#replace-a-live-one-copy-slot) only
  the action missing an output ran again.
- **Compare cost per successful build.** Turn two measurement windows
  into a [standalone report](docs/CACHE_COST.md) with measured writes,
  failed attempts and separate estimates for avoided compute. Check
  [which expensive actions stayed cached](docs/CACHE_COST.md#read-paired-hit-coverage-alongside-cost)
  using the same reference build for both endpoints.

## Choose a deployment

| Start here | What runs | When to use it |
| --- | --- | --- |
| [Single disk](docs/README.md#rust-service) · [Helm](deploy/helm/forge-cache/README.md) | One server and one volume | Keep the setup small when a cache outage is acceptable. |
| [Standard disposable shards](docs/DISPOSABLE_CACHE.md) | One write destination per blob across up to eight stores. [Add capacity once](docs/DISPOSABLE_GROWTH.md) while one group of edges or an enrolled [fleet](docs/DISPOSABLE_FLEET.md) keeps serving. | Save space on rebuildable files through 16 MiB. A missing disk can force a local rebuild. |
| [One-copy large outputs](docs/DISPOSABLE_LARGE.md) | Multiple edges with private spools, independent action shards and one dedicated large owner per digest | Cache rebuildable files through 128 MiB on a fixed roster. A lost owner can force a rebuild. |
| [Persistent local cache](docs/FIRST_BUILD.md#use-a-persistent-cache) | One router, a local action store and three managed owners | Reuse builds and rehearse an owner restart on one Linux host. |
| [Standard team cache](docs/TEAM_CACHE.md#start-from-source) | One endpoint, two router workers, three etcd voters and an initial storage triple | Share files through 16 MiB. Rehearse repair, [backup and restore](docs/TEAM_RESTORE.md), and [upgrades](docs/TEAM_UPGRADE.md) with the systemd user kit. |
| [Local cache for large files](docs/FIRST_BUILD.md#cache-a-project-with-large-file-outputs) | One local authority, three dedicated large owners and separate scratch | Cache files through 128 MiB. The [Bazel trial](docs/VERIFICATION.md#persistent-large-files) checked a 128 MiB output and its 31-byte companion after a clean restart. |
| [Large team cache](docs/TEAM_CACHE.md#install-the-large-profile) | The same shared endpoint with a fresh large catalog, dedicated owners and private worker scratch | Share files through 128 MiB. [Verify a hit after restart](docs/FIRST_BUILD.md#verify-an-installed-large-team-cache). The large profile has no supported backup or restore workflow. |

A storage triple keeps three copies of each distinct blob in its group.
[Compare capacity and failure behavior](docs/CHOOSE_A_CACHE.md#how-many-copies-will-i-pay-for)
before deciding which outputs justify replication.

To move from one disk or a local cache to the team setup, provision a
fresh team catalog and owner volumes. Seed the new endpoint from a build
and verify a warm hit before switching clients. The installed team kit
supports one live append from three to six owners at the same client
address. Check headroom and finish repairs before growing a
[standard team](docs/TEAM_CACHE.md#add-three-owners-without-stopping-the-pool)
or a [large team](docs/TEAM_CACHE.md#append-a-large-owner-triple).

### What survives a failure?

A single-store cache becomes unavailable while its server is down.
With mirrors, a surviving owner can serve a verified copy. Outside a
pending expansion, the two-copy policy can accept eligible uploads on
two owners and record the missing copy for repair. In both large-file
profiles, publishing a new action
requires three verified copies of each dependency. [Recovery rules](docs/CHOOSE_A_CACHE.md#what-happens-when-an-owner-stops)

In the team kit, the surviving worker can accept new connections while
its peer restarts. Clients on the failed connection must reconnect.
Two of three etcd processes must be available to use the shared catalog.
If two stop, a request can fail even with every file on disk.
[Local setups work without etcd](docs/CHOOSE_A_CACHE.md#do-i-need-etcd). The
[deferred-download trial](docs/VERIFICATION.md#deferred-bazel-downloads)
verified all 16 downloads after one owner stopped between action lookup
and file fetch, with router RAM disabled. The
[large-file trial](docs/VERIFICATION.md#stop-a-storage-owner-between-lookup-and-download)
verified a 128 MiB output and its companion after the same kind of interruption.
These trials cover process loss on one host. Independent hardware, power-loss recovery and sustained
pressure remain [production gates](docs/PRODUCTION.md).

### Before sizing a cache

Standard blobs are limited to 16 MiB, with a 3 MiB aggregate batch limit.
The team catalog caps live usage at 65,536 blob receipts, 16,384 actions,
64 MiB of encoded action data and 4,096 outstanding repair tickets. Check
catalog headroom separately from owner disk space with `./team-cache summary`.
For a full catalog or owner volume, start with
[capacity next steps](docs/QUORUM_CAPACITY.md#choose-a-supported-next-step).
For local-owner limits and disk accounting, see [owner capacity](docs/CAPACITY.md#when-owner-capacity-is-low).

## Build and contribute

Use the [documentation index](docs/README.md) and
[contributor guide](CONTRIBUTING.md). Reproduce a recorded workload before
comparing latency or device traffic. [Verification](docs/VERIFICATION.md)

[Project goals](docs/GOALS.md) · [Release roadmap](docs/ROADMAP.md) · [Engineering workflow](AGENTS.md)
