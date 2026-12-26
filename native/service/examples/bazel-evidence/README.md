# Bazel action and output evidence

`bazel-evidence` checks the three-bundle fixture. It reads Bazel's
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

For an existing workspace, use the [side-by-side cache migration guide](../../../../docs/CACHE_MIGRATION.md)
to qualify a new cache and rehearse returning to the prior endpoint.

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
replay=native/service/target/debug/examples/bazel-evidence
service=native/service/target/debug/forge-service
"$replay" run "$service" "$BAZEL"
"$replay" run "$service" "$BAZEL" --cluster
"$replay" run "$service" "$BAZEL" --rolling-restart
"$replay" run "$service" "$BAZEL" --weighted-growth
"$replay" run "$service" "$BAZEL" --live-growth
"$replay" run "$service" "$BAZEL" --live-recovery
"$replay" run "$service" "$BAZEL" --rebuild
"$replay" run "$service" "$BAZEL" --jobs=1 --tree-outputs
"$replay" run "$service" "$BAZEL" --tree-shards
```

Pass `--jobs=1` for the serialized control. Pass `--jobs=3` to select three jobs explicitly.
Select at most one mode in addition to the optional jobs flag.

| Mode | Scenario |
| --- | --- |
| Default | A single owner serves all builds. |
| `--cluster` | Two triples serve builds through a strict three-ack router. |
| `--rolling-restart` | A two-ack router serves warm builds and an edit while one owner in each triple is stopped. The fixture reopens both owners on their original ports. |
| `--weighted-growth` | Stops the original fleet to append a weight-two triple, then exercises moved outputs through an owner outage and repair. [Growth guide](GROWTH.md) |
| `--live-growth` | Appends a triple while the original fleet stays up. A direct ByteStream canary checks a moved bundle on one router connection before and after activation and during a new-owner outage. The mode ends with a strict reopen. [Growth guide](GROWTH.md) |
| `--live-recovery` | Edits an input during owner loss, replaces the volume, appends a triple and verifies copies and cache hits after strict reopen. [One-command launch and recorded results](../../../../docs/VERIFICATION.md#combined-bazel-recovery-trial) |
| `--rebuild` | A strict cluster replaces a failed mirror. The fixture checks the old and new owner pins and materializes cached outputs with the replacement as the affected group's only live owner. [Rebuild guide](../../../../docs/BAZEL_REBUILD.md) |
| `--tree-outputs` | One strict three-owner group serves a declared directory artifact and its downstream consumer. |
| `--tree-shards` | The same replay uses two equal, strict three-owner groups. Offline checks verify the assigned copies and off-group absence before and after strict reopen. |

Both tree modes default to one job and set `FORGE_DIRECTORY_OUTPUTS=1` for the
router and each owner. The tree replay expects both actions to execute during
control, cold, and edit, then both to hit the remote cache during warm and
strict reopen.
Every phase checks the nested binary, zero-byte file, script mode, and
downstream bytes against the fixture. After strict reopen the router must
also return both revisions of both persisted actions. A final stopped-store
check verifies the original and edited Tree descriptors, embedded directory
links, and file payloads on each assigned mirror. The empty file uses the
implicit empty CAS blob. The two-group replay also requires at least one Tree
descriptor and nonempty descendant to land in different groups. It verifies
exactly three stored copies of each nonempty closure object by comparing the
assigned owners' bytes and checking the other owners' stopped indexes for
absence. Embedded children are authenticated through the Tree. A result that
also publishes the separate Directory form requires its root and child
objects on their own assigned triples. The two audits bracket a strict
restart with the same owner identities and ordered ports. These replays
cover process restart on one Linux host.

The runner checks the Bazel version before starting Forge services on
`127.0.0.1`. It uses a private, mode-0700 scratch directory for the stores,
fixture, Bazel home, temporary files, user root and all output bases. The
runner provides a clean child environment,
disables Bazel configuration files and repository downloads, uses batch
mode and caps the Bazel JVM heap at 512 MiB. The host supplies network
isolation.

The default single-owner replay expects the following results.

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
between polls. The runner checks service shutdown and removes its scratch tree on
success or a reported failure. Forced termination of the runner itself can
leave scratch files behind.

These synthetic scenarios share a single physical host and small
corpus. Both growth modes require inventory evidence and direct reads
of the edited outputs from the pinned returning owner. The live append
runs between Bazel builds. The canary samples the same connection at
distinct checkpoints. Independent host loss, power loss and sustained
foreground traffic during cutover require separate trials.

Use the [Bazel storage cost replay](COST.md) for phase-bounded
single-owner measurements.

The Rust runner embeds `test/bazel/BUILD.bazel` and `test/bazel/bundle.bzl`
from the current checkout. The retired Python drivers and unit fixtures
are preserved under `test/bazel` in checkout
`7372f1daaf78336f9e97981c8e434ed71236370b`.
