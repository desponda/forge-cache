# Qualify a local team cache with a Rust workspace

Build and test three existing Forge utilities using Bazel. Each tool has a
binary, a test binary, a test result, and a report. A combined report brings
the workspace to 13 cacheable actions. The inputs to the disk report are
synthetic snapshots. The trial reads no devices or production files.

Use a disposable, trusted loopback cache that is already running. The
trial writes synthetic entries, leaves them in the cache, and does not
start, stop, or reconfigure any service. Use the
[team setup](../../docs/TEAM_CACHE.md) for the service lifecycle.

## Run from a clean checkout

Supply absolute paths to standalone Bazel 7.6.1, a native Linux Rust compiler
(Rust 1.89 or later with the matching sysroot and a native C linker on
`/usr/bin:/bin`), and `forge-service` with the
[`explain` command](../../docs/CACHE_DIAGNOSIS.md). Use Bash and the usual
Linux command-line utilities, including `timeout` and `sha256sum`.
Choose an existing scratch directory on a disposable filesystem with at
least 1 GiB free and working executable permissions.

```sh
test/team-workspace/run.sh --disposable-cache grpc://127.0.0.1:19000 \
  /opt/tools/bazel /opt/rust/bin/rustc /opt/forge/bin/forge-service /scratch
```

The runner stages the local Rust sources and Bazel rules into fresh
scratch, ignores Bazel RC files, and disables repository downloads and
Bzlmod. Bazel uses two jobs, a 512 MiB JVM heap, and a 75-second deadline per
build. Each phase has a separate Bazel output base. A unique input per run
makes cold results independent of previous trials. The cold and edit phases
upload, and the warm and repeat phases only read.

| Phase | Remote hits | Local executions |
| --- | ---: | ---: |
| Cold | 0 | 13 |
| Warm | 13 | 0 |
| Edit | 11 | 2 |
| Repeat the edited build | 13 | 0 |

Read `explain-warm-edit.txt` in the printed evidence directory. It should
show the input change in `fixtures/after.stat`, then the derived change in
`disk.report` consumed by `release.report`. The verifier checks every saved
hash against the original artifact in each phase's retained Bazel output
base, checks copied small outputs byte-for-byte, and requires all six ELF
outputs to remain present and match their hashes. It reruns `forge-service
explain` on each pair of raw phase JSON logs and requires byte-identical
explanations. It fails on an unexpected cache outcome, build error, or cache
warning.

Keep the whole scratch directory, including the sibling `base-cold`,
`base-warm`, `base-edit`, and `base-repeat` output bases, for offline
inspection or failure replay. Supply the evidence directory and the same
trusted Forge executable used for the trial:

```sh
test/team-workspace/verify.sh \
  /absolute/path/printed/by/the/runner/evidence \
  /opt/forge/bin/forge-service
```

The verifier accepts only the runner's `evidence` directory, its exact
sibling phase output bases, and a canonical absolute executable path.
Each phase records the relative output directory in a 256-byte maximum
receipt. The verifier accepts only the expected fastbuild directory
shape beneath the original output base and rejects redirected paths. It
checks only the known artifact names, bounds receipts and Forge output to
1 MiB, bounds each build output to 8 MiB, and gives each explanation a
10-second deadline. A managed runner sets `FORGE_WORKSPACE_MANAGED=1` to use
GNU `timeout --foreground` for those explanation subprocesses so the outer
process group can stop descendants.

This checks one pinned toolchain on one Linux machine. The rules use the
supplied host compiler and linker. The trial does not establish cross-host
cache compatibility, physical replica correctness, performance, or
individual RPC outcomes.
