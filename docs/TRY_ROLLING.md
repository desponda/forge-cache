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
