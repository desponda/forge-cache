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
replacement and refills it. Both actions must hit through both frontends
after the frontends reopen their original roots. Each build checks the
exact output bytes and local or remote execution counts.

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
