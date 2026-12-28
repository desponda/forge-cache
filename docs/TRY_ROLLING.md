# Try rolling one-copy storage with Bazel

Run the trial from the checkout on unprivileged Linux.

```sh
BAZEL=/absolute/path/to/bazel ./try-forge --rolling
```

Omit `BAZEL` if standalone Bazel 7.6.1 is already on your path. The
trial also needs Cargo, Rust 1.89 or newer, Bash 4.4 or newer, GNU
coreutils, and nine free IPv4 loopback ports `19000` through `19008`.
Set `TMPDIR` to a writable scratch location with at least 1 GiB free
after compilation. Set `CARGO_NET_OFFLINE=true` if the Rust dependencies
are already cached.

The trial uses its own Bazel workspace and a fresh output base for every
build. Two frontends start with separate, bound control roots. A build
seeds two actions and a second build verifies both remote hits. The
trial stops one CAS owner, checks that the healthy action still hits
and the affected one runs locally, then activates a fresh pinned
replacement and refills it.

The same two frontends then grow the cluster from two to three stores.
A third action uploads two outputs at that point. After adding the
fourth store, the trial restarts every service with its original state.
Both frontends must still serve the original actions and the third
action, whose outputs now map to a different store. None of the final
builds may upload a replacement. Each of the 15 builds checks output
bytes and remote hits or local executions.

The [one-copy growth procedure](OWNER_ROTATION.md#add-capacity) covers
the upgrade before a second addition. These builds run between changes.
For continuous probes during replacement use the
[separate traffic fixture](../test/disposable-cache/README.md#rolling-replacement-with-foreground-traffic).

Look for `FORGE_DISPOSABLE_ROLLING_PASS` after the trial stops its
listeners. Its evidence directory holds placement reports, process
logs, Bazel execution logs and output digests. The launcher prints a
fresh scratch location on every invocation and retains failed runs for
inspection. To repeat the trial, run the same command again.

For a different port range or for the outage drill with uploads enabled,
see the [fixture commands](OWNER_ROTATION.md#stop-conditions-and-fixture).
The [rolling procedure](OWNER_ROTATION.md) covers operator-managed
stores and recovery. This trial leaves no endpoint running for your
workspace. Losing the sole CAS copy after a hit can interrupt a download.

## Measure outage and refill

Build the service and accounting tool from the same revision.

```sh
cargo build --release --locked --manifest-path native/service/Cargo.toml \
    --bin forge-service --example disk-deltas
bin="$PWD/native/service/target/release"
bash test/disposable-cache/rolling.sh --with-uploads \
    --measure-device vdb /one/data "$bin/forge-service" \
    "$(command -v bazel)" /scratch/trial
```

This example assumes a Linux guest with a dedicated ext4 filesystem on
a whole virtio disk named `vdb`. Use an empty, owned directory on that
disk for `/one/data` and a fresh directory on another device for
`/scratch/trial`. Keep other activity off the owner disk. Set `run` to
the printed evidence directory, then check the counters.

```sh
"$bin/examples/disk-deltas" --outage "$run/outage.tsv"
```

Require a passed trial and four verified windows. In four fresh ARM64
guest boots with Bazel 7.6.1, all nine builds per boot completed.
The seed, healthy-only check and final hits also ran outside these
windows. Rebuild disables uploads after replacement. Refill enables
them for the same targets. Each row shows the range across boots.

| Build | Remote hits | Local runs | Writes | Bytes written | Flushes | Device busy ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Warm | 2 | 0 | 1 | 0 | 1 | 3–5 |
| Owner absent, upload warning | 1 | 1 | 1 | 0 | 1 | 0 |
| Rebuild | 1 | 1 | 1 | 0 | 1 | 4–6 |
| Refill | 1 | 1 | 31 | 233,472 | 12 | 44–50 |

The guest reported zero completed device reads in these short windows.
Cached pages can satisfy reads. All CAS and action stores share the
measured disk. Samples include filesystem activity and the explicit
drain, and exclude compiler scratch. They cannot identify physical
media writes, cloud charges or sustained IOPS. The `*-weighted.out`
reports use execution times from the seed after each window closes.
Use the [separate traffic fixture](../test/disposable-cache/README.md#rolling-replacement-with-foreground-traffic)
to check successful reads during foreground work and staggered activation.

## Overlap builds under CAS and action quotas

Use the same unprivileged Linux prerequisites. Supply absolute paths
to a release service binary, standalone Bazel 7.6.1 and an empty owned
scratch directory. Keep the nine loopback ports free.

```sh
bash test/disposable-cache/rolling.sh --with-pressure "$FORGE" "$BAZEL" "$SCRATCH"
bash test/disposable-cache/test-rolling-pressure.sh
```

The Linux `bazel-cluster` job runs the portable checks and this workload
with the checkout's debug service, the pinned Bazel binary and fresh
runner scratch. It requires a successful exit and the pressure completion
marker within a five-minute trial deadline. Device accounting remains
a separate experiment. Use a release build for measurements.

This is the `forge rolling pressure v1` workload. It uses two enrolled
rolling roots at one active placement, four dedicated turnover CAS
owners. Each owner is capped at 8,191 bytes, 16 objects and 16 parts.
Each of the two action authorities is capped at one record and 64 KiB. An upload-disabled calibration
build selects distinct action keys with the edited targets on the
same action shard, opposite the read-only witness. Selection is bounded
to 16 candidates per edit. The two concurrent waves launch fresh Bazel
output bases through different edges. Each read-only build must hit
and verify its unchanged output. Each edited build must run locally
and upload with fallback and remote retries disabled.

A CAS owner can hold one 4 KiB output plus Bazel's small Action and
Command blobs. Two distinct 4 KiB outputs still cannot fit on one
owner. The first edit republishes the same 4 KiB under a new action key.
The old action must rebuild while the new action hits and the payload
bytes stay exact. The second edit publishes new bytes on the already
byte-constrained CAS slot. A new read-only hit verifies that the exact
replacement is still indexed. Pinned capacity samples reconcile indexed
and segment bytes, including bookkeeping. Direct segment checks confirm
the exact new payload and unchanged witness alongside those hit proofs.
The trial strictly reopens every process on the original stores, roots, layout and ports,
then verifies the survivors and a retired-action rebuild with uploads
off. Expect 13 verified builds after calibration. The completion marker
is `FORGE_DISPOSABLE_ROLLING_PRESSURE_V1_PASS`.

Retain the raw Bazel logs, execution records, exit codes, exact-output
ledger and capacity observations. A successful local execution for an
expected miss counts as a successful build. Nonzero exits remain
failures. The failure ledger flags explicit download-related diagnostics
separately and leaves other failures unclassified. Execution logs alone
do not establish a gRPC status. The launch ledger reports elapsed
build time, time from the common release gate to launch, and verified
overlap of the two invocation intervals. RPC queue timings are
unavailable on these typed owners. Capacity peaks are the largest
**sampled** value after drained phases. They exclude transient scratch,
filesystem allocation and action index overhead.

For device accounting add
`--measure-device vdb /one/data` immediately after `--with-pressure`.
The existing pinned whole-device checks apply. Retain the raw counters
and `device.cost` from each wave. Each window spans both builds and the
filesystem drain. Divide its counts by its two verified builds once
per wave. A failed wave retains the raw samples and has no verified
cost denominator. Require the final pass marker and both post-wave capacity
receipts before using either denominator. These are guest-visible device operations, including
other filesystem work in the window. They establish neither physical
media writes nor independent-host performance. The pressure trial
holds placement fixed and does not stop a CAS owner during a build.
