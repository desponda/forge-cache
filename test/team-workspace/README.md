# Qualify a local team cache with a Rust workspace

Build and test three existing Forge utilities using Bazel. Each tool has a
binary, a test binary, a test result, and a report. A combined report brings
the workspace to 13 cacheable actions. The inputs to the disk report are
synthetic snapshots. Both disk compilation actions declare the meter
and its two Rust modules. The trial reads no devices or production files.
Use Linux x86-64 or ARM64 for these standalone builds.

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
trusted Forge executable used for the trial. The verifier compares plain
explanation reports byte for byte. To replay a capture made before
`Action identities matched` was added, keep the original executable.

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

## Check execution-time-weighted cache hits

After the four-phase run, point the offline acceptance tool at the
printed evidence directory. Build matching `forge-service` and
`bazel-evidence` binaries from this checkout with
`cargo build --offline --locked --manifest-path native/service/Cargo.toml --bin forge-service --example bazel-evidence`.

```sh
"$BIN/examples/bazel-evidence" workspace-weighted "$BIN/forge-service" "$EVIDENCE_DIR"
```

Set `BIN` to the build output directory and `EVIDENCE_DIR` to the runner's
printed path. The command reads the four finished Bazel 7.6.1 execution
logs and writes one JSON result after all six comparisons pass. It
reuses the same cold receipt as a zero-hit control. Cold to warm credits
all timed actions. Cold to edit and cold to repeat exclude the changed
`disk.report` and `release.report` actions, even when the edited results
hit on repeat. Warm as the reference yields no eligible local execution.
In a private copy of the warm log, the checker removes one timed action's
hit marker and requires both its match and its weight to be excluded.

The checker derives nanosecond totals from the recorded reference
durations. A reference action without a positive duration earns no
weight. The trial needs at least one timed changed action and one timed
unchanged action to distinguish the cases. No measured duration is
used as a speed threshold. The command runs offline and leaves the
original receipts intact. Keep the original build and output checks from
the runner alongside this timing report.

This checks one pinned toolchain on one Linux machine. The rules use the
supplied host compiler and linker. The trial does not establish cross-host
cache compatibility, physical replica correctness, performance, or
individual RPC outcomes.
