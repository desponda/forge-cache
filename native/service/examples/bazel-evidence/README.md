# Bazel action and output evidence

`bazel-evidence` checks the three-bundle fixture used by
[`test/bazel/check.py`](../../../../test/bazel/check.py). It reads Bazel's
concatenated JSON execution log and requires one action record per requested
artifact. The expected misses are explicit filenames. Every other requested
action must report a remote cache hit. Each output is compared byte for byte
with an independent evaluation of the current inputs. The report includes the
verified byte length and SHA-256 for each artifact.

Use one private scratch root per run. The tool creates `ROOT/fixture` and
refuses to reuse it. For each phase, Bazel writes its output tree to
`ROOT/PHASE` and execution log to `ROOT/PHASE.json`. The build caller must
check that both paths are absent before starting Bazel, require a successful
build, and verify the phase before editing the fixture or running another
phase. Bazel updates its `bazel-bin` symlink with each new output base.
Verification refuses a symlinked output base, a `bazel-bin` pointing at a
different tree, symlinked artifacts, and unrequested index files. The fixture
and its logs are trusted local test inputs. Keep the fixture quiescent while
verifying it.

## Offline tests

From the repository root on Linux with the locked Rust packages already cached:

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example bazel-evidence
cargo clippy --offline --locked --manifest-path native/service/Cargo.toml --example bazel-evidence -- -D warnings
```

The tests create disposable execution logs and output files. They exercise
mixed hits and misses, exact size and digest reporting, stale artifacts,
malformed evidence, and input bounds. Simulated children exercise all phases,
process startup and timeout, failure diagnostics, and scratch cleanup. Logs are limited to 4 MiB and 1,024
records. Each source is limited to 64 KiB. The tests require symlink support.

## Live replay

Use Linux with an already installed standalone Bazel 7.6.1 binary and
outbound access restricted to loopback. Build the owner and runner offline
from the repository root. Pass the path to the pinned Bazel binary as
`BAZEL`.

```sh
cargo build --offline --locked --manifest-path native/service/Cargo.toml --bin forge-service --example bazel-evidence
native/service/target/debug/examples/bazel-evidence run \
  native/service/target/debug/forge-service "$BAZEL"
```

Pass `--jobs=1` for the serialized control. The default uses three jobs.
The runner checks the Bazel version before starting a fresh Forge owner
on `127.0.0.1` with an ephemeral port. It uses a private, mode-0700 scratch
directory for the owner store, fixture, Bazel home, temporary files, user
root, and all output bases. The runner provides a clean child environment,
disables Bazel configuration files and repository downloads, uses batch
mode and caps the Bazel JVM heap at 512 MiB. The host supplies network
isolation.

| Phase | Remote hits | Local executions |
| --- | ---: | ---: |
| Cold | 0 | 3 |
| Warm | 3 | 0 |
| Request the index output group | 3 | 3 |
| Repeat the index output group | 6 | 0 |
| Edit the admin input | 4 | 2 |
| Edit the shared input | 2 | 4 |
| Warm replay of both edits | 6 | 0 |

Every phase uses the validator above and emits its exact artifact sizes and
digests. The version check and owner startup each have a 10-second deadline.
Each build has a 90-second deadline, with a 5-second reap allowance on
forced shutdown. Diagnostics are polled for growth beyond 1 MiB and failures
include up to the last 4 KiB of relevant output. These limits allow writes
between polls. The runner stops the owner and removes its scratch tree on
success or a reported failure. Forced termination of the runner itself can
leave scratch files behind.

Use the existing Python replay for distributed outage, inventory, and repair
checks. Compare the live single-owner result with the Python fixture before
changing the CI replay.
