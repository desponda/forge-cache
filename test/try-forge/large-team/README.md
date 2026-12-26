# Shared large-cache Bazel trial

Use prebuilt normal Linux `forge-service` from the candidate with
`quorum-init-large`, standalone Bazel 7.6.1, a native Rust compiler with
edition 2024 support, and etcd and etcdctl 3.7.5. The guest needs Bash 4.4+
and GNU command-line tools including `timeout`, `setsid` from util-linux,
and procfs. Build the matching `quorum-audit` example. Use private scratch on ext4 or an equivalent filesystem
with `O_TMPFILE` and at least 3 GiB free. Leave loopback ports 19000–19001,
19101–19103, 19201–19203 and 19301–19303 free.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example quorum-audit
TMPDIR=/path/to/test-volume bash test/try-forge/large-team/run.sh \
  /path/to/forge-service /path/to/bazel /path/to/native/rustc \
  /path/to/etcd /path/to/etcdctl /absolute/path/to/quorum-audit
```

The trial enrolls a fresh two-ack catalog with three real voters and three
large owners. A cold Bazel build writes the shared 128 MiB fixture and its
31-byte companion through router A. Router B then serves the action in a
fresh output base. With one owner stopped, router A must still serve the
same action. Both routers and all three original owner volumes reopen,
and each new router process serves the action again. Every read-only build
must record one remote hit and zero local executions, and both outputs
must match their fixed lengths and SHA-256 digests.

The Rust audit requires both exact output receipts, one exact action
closure, complete inventories at one cut, and zero repair debt. Bazel
7.6.1 can also upload the Action and Command protos. The audit permits
a small receipt matching the action key and at most one additional
small receipt accompanying it. The inventory proves the Action key and
size. It does not expose the Command reference. All inventoried rows
must match the cold audit after owner loss and strict reopen. Pinned
owner health and catalog receipts are the evidence for enrollment and
publication. Coverage is limited to one Linux host, one owner stopped
after upload, and clean process restarts with the same voters. The trial
does not exercise degraded writes, pool orchestration, growth or
independent physical readback of each replica.

The script uses private owner stores, two distinct spool directories,
bounded waits and a fresh Bazel output base per build. On success it
closes every test listener and removes its private directory. On failure
it terminates the test's process groups and prints the retained directory
for diagnosis. The unrelated user environment is excluded from service
and Bazel invocations.

Run the offline health and inventory assertions with
`cargo test --offline --locked --manifest-path native/service/Cargo.toml --example quorum-audit large::tests`.

## Deferred download after an action hit

For the deferred mode also build the existing Linux `quorum_pool`
integration test executable. Pass that executable's absolute path after
`--deferred`. Use the Linux environment that contains Bash 4.4+ at
`/bin/bash` and the trial binaries. An Alpine or BusyBox bootstrap shell
can enter a Debian chroot and hand off to Bash there. Running the fixture
directly with `sh` fails, and Bazel's embedded genrule setup also expects
a shell with `pipefail`.

Run from the checked-out source root. Resolve the paths to the binaries
and the executable scratch directory inside the same Linux environment
before launching. Cargo's `--no-run` output identifies the test executable.
Confirm it lists `deferred::large_team_relay` before starting the trial.

```sh
cargo test --no-run --offline --locked --manifest-path native/service/Cargo.toml \
  --test quorum_pool
/absolute/path/to/test-quorum_pool --exact deferred::large_team_relay --ignored --list
TMPDIR=/path/to/test-volume bash test/try-forge/large-team/run.sh \
  --deferred /absolute/path/to/test-quorum_pool \
  /path/to/forge-service /path/to/bazel /path/to/native/rustc \
  /path/to/etcd /path/to/etcdctl /absolute/path/to/quorum-audit
```

The cold build still seeds the same two output files. In the owner-loss
phase a new output base builds a local consumer with
`--remote_download_outputs=minimal` and uploads disabled. The bounded
loopback relay observes an ActionCache response with terminal success
and both exact output digests at the router side of the relay. That
marker does not time when Bazel has consumed the response. The shell
also waits for a separate local gate action to block. It then stops owner 19101 and confirms the
listener is closed before releasing the gate. Any Bazel CAS request
for either output before release invalidates the trial. The router's
internal owner checks during ActionCache lookup are outside this client
download witness.

The relay requires both complete output requests after release. The
consumer hashes both materialized files and checks their lengths against
the fixture. The execution log must show one remote hit and only the
two expected local actions. Next, only the stopped owner rejoins on its
original volume with strict open enabled. The existing routers keep
running. The health audit checks all pinned members and a fresh Bazel
base verifies another read-only hit. The full strict reopen and catalog
checks then run as in the standard trial. Routed hits do not identify
which replica served the bytes. The relay uses an ephemeral loopback
port and streams the ByteStream response.
