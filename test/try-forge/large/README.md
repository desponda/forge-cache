# Large cache launcher acceptance

Opt in from a Linux checkout with Bash, standard GNU command-line tools,
`setsid`, native Rust and Cargo, and installed standalone Bazel 7.6.1.
Cargo's locked dependencies must already be cached. The test builds Forge
through the normal `try-forge` path and uses its normal Cargo target
directory. Set `CARGO_TARGET_DIR` if you already use a separate build target.

Use a local filesystem that supports `O_TMPFILE` and reopening through
`/proc/self/fd`. Allow at least 2.5 GiB free under `TMPDIR`, plus space for
the native build target. Leave loopback ports 19092 and 19101–19103 free.

```sh
BAZEL=/path/to/bazel TMPDIR=/path/to/test-volume \
  bash test/try-forge/large/run.sh
```

`BAZEL` defaults to `bazel` on PATH, and `TMPDIR` defaults to `/tmp`.
The test creates a private workspace, cache and separate preexisting spool
under `TMPDIR`. It uses one Rust-generated 128 MiB output and a 31-byte
companion. The cold build completes its upload synchronously. Warm and
strict-reopen builds use fresh Bazel output bases with uploads disabled.
Each must report exactly one remote action hit and zero local executions,
and both materialized outputs must match fixed SHA-256 digests. The
digest appears in all three owner indexes after the cold build and before
the reopened client starts. Missing scratch and a standard-profile reopen
must fail without changing the test cache.

The launcher is stopped with SIGTERM and the test checks that all service
listeners close. Startup, builds and shutdown have deadlines. Success
removes the disposable test directory. A failure leaves it in place and
prints its path for inspecting the Bazel logs, execution logs, and launcher
and inventory receipts. The test covers clean process restart on one
Linux host.
