# Forge Cache

[![Verify and release](https://github.com/desponda/forge-cache/actions/workflows/verify.yml/badge.svg?branch=main)](https://github.com/desponda/forge-cache/actions/workflows/verify.yml)
[Quick start](#try-it-on-linux) · [Run a cache](#cache-your-own-project) · [Operations](docs/README.md) · [Architecture](docs/ARCHITECTURE.md) · [Contribute](CONTRIBUTING.md)

**A Rust remote build cache for Bazel on Linux.** Reuse build outputs,
find out why a target rebuilt, and keep serving cached files while a
storage process restarts.

The difficult moment comes *after* a cache hit. Bazel has decided to skip
an action. What happens if the storage process holding its output goes
offline before Bazel downloads it? In a [real Bazel trial](docs/VERIFICATION.md#deferred-bazel-downloads),
Forge served **all 16 delayed downloads** from the surviving copies with
the router RAM cache disabled.

> [!NOTE]
> **Pre-production.** Try Forge on a trusted, isolated Linux host.
> The normal service listens on loopback. The [release roadmap](docs/ROADMAP.md)
> tracks independent host loss, long-running storage pressure and performance.
> A project license is pending. Vendored schemas retain their upstream terms.

## Try it on Linux

From a checkout with Rust 1.89 or newer, a C toolchain and standalone
Bazel 7.6.1, run the disposable trial as an unprivileged user.

```sh
./try-forge
```

The trial uses a fresh Bazel output base for each build, so local
outputs cannot explain the remote hits.

| During the trial | What to look for |
| --- | --- |
| Build from scratch | Six actions run and populate the cache. |
| Rebuild the same target | All six actions hit the remote cache. |
| Stop one owner and edit an input | Four actions hit. Only the two affected actions rerun. |
| Replace the volume, grow online and restart | Forge checks the build outputs and all 24 assigned copies. |

To see the same idea with a real compiler, run
[`./try-forge --rust-workspace`](docs/FIRST_BUILD.md#build-three-rust-tools).
It compiles and tests three Rust utilities with one owner offline, changes
one input, then checks the repaired copies after that owner returns.

## Cache your own project

Start a persistent cache in the foreground from the Forge checkout. Pick
a **new** directory under an existing parent. This command builds the
service with Cargo. It does not require Bazel on the cache host.

```sh
./try-forge --new-cache "$HOME/forge-cache-data"
```

Wait for `127.0.0.1:19092 inventory=127.0.0.1:<port>`. In another terminal
on the same host, run a build from your Bazel workspace.

```sh
bazel build --remote_cache=grpc://127.0.0.1:19092 //...
```

Open `http://127.0.0.1:<port>/` with the announced inventory port to see
storage capacity, replica placement and which blobs are in RAM. Press
**Ctrl-C** in the first terminal to stop. Reopen the same stores from the Forge checkout.

```sh
./try-forge --resume-cache "$HOME/forge-cache-data"
```

Resume refuses an empty or incomplete installation. The launcher uses
three local storage processes, two acknowledgements per write and a
32 MiB router cache that admits verified blobs on the second read.
[Check a real remote hit after restart](docs/FIRST_BUILD.md#use-a-persistent-cache).

## Why use Forge?

| When you need to… | How Forge helps |
| --- | --- |
| Understand a slow rebuild | [Compare two Bazel execution logs](docs/CACHE_DIAGNOSIS.md) to see which actions ran locally and which inputs changed. |
| Locate a cached file | Paste its SHA-256 into the [dashboard](docs/CLUSTER_DASHBOARD.md). See its shard and which owners index it. [Scrub](docs/SCRUB.md) to verify the bytes. |
| Avoid repeated disk work | [Router RAM](docs/ROUTER_RAM.md) can serve hot blobs from any shard. Ordinary reads do not move a blob on disk to refresh its age. |
| Reuse data across builds | Content-defined chunking lets one owner store unchanged regions once, even when edits shift their offsets. [Measure write amplification](docs/MEASURING_WRITES.md) on your workload. |
| Add storage or replace a failed disk | Follow the team procedures for [online growth](docs/QUORUM_GROWTH.md) and [member replacement](docs/QUORUM_REPLACE.md). |

## Choose a deployment

[Compare setups](docs/CHOOSE_A_CACHE.md) by file size, outage behavior
and how much you want to manage.

| Setup | What runs | Good fit |
| --- | --- | --- |
| [Single store](docs/README.md#rust-service) · [Helm](deploy/helm/forge-cache/README.md) | One server, one volume | Minimal setup when losing the cache is acceptable. |
| [Local cluster](docs/LOCAL_CLUSTER.md) | One router with a local action store and three storage processes | A persistent development cache with automatic owner restart. |
| [Large files](docs/FIRST_BUILD.md#cache-a-project-with-large-file-outputs) | One local authority, three dedicated owners and separate scratch | Cache Bazel actions that produce files through 128 MiB. |
| [Team cache](docs/TEAM_CACHE.md) | Two router workers behind one listener, three metadata voters and groups of three storage processes | Rehearse sharding, repair, [backups](docs/TEAM_RESTORE.md) and [upgrades](docs/TEAM_UPGRADE.md) on one host. |

**What a replica buys you.** Each shard has three storage owners. With
two acknowledgements enabled, writes can continue during one owner
outage. Forge records missing copies for repair. Replication costs
extra storage and writes. Processes sharing a machine also share its
failure domain. The team service needs a metadata majority, and
clients on a failed router worker must reconnect.

**Before sizing a deployment.** Standard blobs are limited to 16 MiB.
The [128 MiB trial](docs/VERIFICATION.md#persistent-large-files) checks
both a large output and its companion file after restart. This mode uses
a local action store. An optional [file check at the owner](docs/LARGE_ROUTER.md#opt-in-to-action-dependency-verification)
keeps file contents off the network during an action lookup. Downloads
still transfer the file.

The separate shared catalog enforces independent limits of 65,536 blob
receipts, 16,384 actions and 64 MiB of encoded action data. Two-ack
mode also caps outstanding repairs at 4,096. A full catalog can refuse
writes while disks still have space.
[Measure headroom](docs/QUORUM_CAPACITY.md) before filling it.
[Receipt retirement](docs/QUORUM_TURNOVER.md) requires an explicit
format upgrade. Recovering disk blocks is a separate step.

## Build and contribute

Start with the [contributor guide](CONTRIBUTING.md) or the
[documentation index](docs/README.md). For performance work, compare
[reproducible trials](docs/VERIFICATION.md) with the same durability
settings and report both tail latency and device traffic.

[Project goals](docs/GOALS.md) · [Release checks](docs/PRODUCTION.md) · [Design decisions](docs/ARCHITECTURE.md) · [Engineering workflow](AGENTS.md)
