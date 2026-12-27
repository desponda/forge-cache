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
  failed attempts and separate estimates for avoided compute.

## Choose a deployment

Start with where you want to run Kiln.

| | Start here | What to expect |
| --- | --- | --- |
| **Local** | [Cache your own project](#cache-your-own-project) | One Linux host, persistent storage and a dashboard. Restart the cache and check that the next build reuses your work. |
| **Cluster** | [Try a disk replacement](docs/TRY_ROLLING.md) | Keep two frontends running. Lose a storage node, rebuild only the affected target and bring an empty disk into service at the same client addresses. |

### Local

Run `./try-forge --new-cache DIR` for a persistent project cache. The
launcher manages three storage processes on one host. For a single
process and one volume, use the [standalone server](docs/README.md#rust-service)
or its [Helm chart](deploy/helm/forge-cache/README.md).

### Cluster

Start with `./try-forge --rolling` to rehearse a failure on one Linux host.
This is an isolated Bazel trial. It leaves no service running.

For a longer trial, choose how to handle a missing disk.

- **Rebuild missing outputs.** [Store one copy](docs/OWNER_ROTATION.md)
  per file. Keep healthy shards online while replacing a lost disk.
  A build can still fail if a file disappears after a cache hit.
- **Keep serving from another copy.** The [team kit](docs/TEAM_CACHE.md#start-from-source)
  runs two routers behind one address and keeps three copies of each
  distinct blob. It needs a shared catalog and more storage.
  [Compare capacity and failure behavior](docs/CHOOSE_A_CACHE.md#how-many-copies-will-i-pay-for).

**Plan before provisioning.** These layouts have different on-disk state.
Moving between them requires a fresh destination and a
[staged migration](docs/CACHE_MIGRATION.md). Online growth is limited to
[one addition up to eight stores](docs/OWNER_ROTATION.md#add-capacity)
for a standard rolling cluster or [three to six owners](docs/TEAM_CACHE.md#add-three-owners-without-stopping-the-pool)
for the installed team kit. Files over 16 MiB need a
[large-file layout](docs/CHOOSE_A_CACHE.md#which-setup-fits) from the start.

Both walkthroughs use a single physical host. Separate hosts, sustained
turnover and much larger clusters are [qualification work](docs/ROADMAP.md).

### What survives a failure?

With one copy, expect a miss when the only owner is down. With three
copies, a surviving owner can serve verified bytes. Any client that
loses an open connection must reconnect. The team kit also needs
two of its three catalog voters. Review [failure behavior](docs/CHOOSE_A_CACHE.md#what-happens-when-an-owner-stops)
and [recovery trials](docs/VERIFICATION.md#deferred-bazel-downloads)
before relying on either policy.

### Before sizing a cache

Check [catalog limits](docs/QUORUM_CAPACITY.md) separately from disk
capacity. Adding storage does not lift the team catalog's limit of 65,536
blob receipts and 16,384 actions.

## Build and contribute

Use the [documentation index](docs/README.md) and
[contributor guide](CONTRIBUTING.md). Reproduce a recorded workload before
comparing latency or device traffic. [Verification](docs/VERIFICATION.md)

[Project goals](docs/GOALS.md) · [Release roadmap](docs/ROADMAP.md) · [Engineering workflow](AGENTS.md)
