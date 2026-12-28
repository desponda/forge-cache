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

Keep this directory on persistent local storage if it must survive a host
reboot. Neither tmpfs nor ephemeral storage guarantees persistence.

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
To stop using Kiln, [check a local build without it](docs/FIRST_BUILD.md#build-without-kiln).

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

| Where | First step | What to expect |
| --- | --- | --- |
| **Local** | [Cache a project](#cache-your-own-project) | Run `./try-forge --new-cache DIR` on one Linux host. Keep the directory and reuse builds after restart. |
| **Cluster** | [Try a disk replacement and expansion](docs/TRY_ROLLING.md) | Run `./try-forge --rolling` to replace a lost disk, grow from two stores to four and verify the same builds after restart. The trial stops when the checks finish. |

### What survives a failure?

With [one copy](docs/OWNER_ROTATION.md), healthy shards keep serving.
A missing file can mean a local rebuild. Losing the only copy between
a hit and a download can still break the build.

With [three copies](docs/TEAM_CACHE.md#start-from-source), another owner
can serve the file. The team kit runs two routers at a single address.
Clients may need to reconnect. Two of the three catalog voters must
remain available. [Compare storage costs and recovery](docs/CHOOSE_A_CACHE.md).
For independently managed storage nodes on replaceable disks, see the
[ephemeral storage guide](docs/EPHEMERAL_STORAGE.md).

### Before sizing a cache

Both walkthroughs use a single host. Rolling one-copy clusters can
[add up to eight stores at a time](docs/OWNER_ROTATION.md#add-capacity)
without changing the client address. A [Linux trial](docs/VERIFICATION.md#wide-rolling-placement)
reached 11 stores. The roster format allows 1,024 slots. Each upload
goes to one store. Above eight slots, a lookup checks at most two
locations per digest. Existing files stay in place, but growth can
make an older copy unreachable and trigger a rebuild.
The team kit can [grow from three to six owners](docs/TEAM_CACHE.md#add-three-owners-without-stopping-the-pool)
and has separate [catalog limits](docs/QUORUM_CAPACITY.md).

Choose a [large-file layout](docs/CHOOSE_A_CACHE.md#file-size-and-growth)
up front for files over 16 MiB and through 128 MiB. Switching layouts
requires a [fresh destination](docs/CACHE_MIGRATION.md).
[Multi-host and scale testing](docs/ROADMAP.md) remains open.

For a full catalog or owner volume, start with
[capacity next steps](docs/QUORUM_CAPACITY.md#choose-a-supported-next-step).
For local-owner limits and disk accounting, see [owner capacity](docs/CAPACITY.md#when-owner-capacity-is-low).

## Build and contribute

Use the [documentation index](docs/README.md) and
[contributor guide](CONTRIBUTING.md). Reproduce a recorded workload before
comparing latency or device traffic. [Verification](docs/VERIFICATION.md)

[Project goals](docs/GOALS.md) · [Release roadmap](docs/ROADMAP.md) · [Engineering workflow](AGENTS.md)
