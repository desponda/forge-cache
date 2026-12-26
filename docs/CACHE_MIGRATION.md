# Warm a new Bazel cache beside an existing cache

Move one target at a time. Keep the existing cache running and retain
the current client configuration. Provision the new service with its
own cache root, owner stores, and catalog if applicable. Use two distinct
loopback endpoints on the trusted Linux host. Two listeners backed by the
same stores are insufficient. For a new service, use the appropriate
[local or team deployment](CHOOSE_A_CACHE.md).

Use an installed standalone Bazel 7.6.1 and a trusted, quiescent
workspace with a WORKSPACE file. Choose one cacheable target that
already hits on the existing cache and builds with the default
configuration, the system toolchain, and local dependencies. The runner
ignores Bazel RC files, disables repository downloads and Bzlmod, and
starts a separate batch invocation for each phase. Use an offline host
for a self-contained rehearsal. Treat build and repository rules as
trusted code.

## Qualify a canary and rehearse rollback

Build the runner with the locked dependencies already cached.

```sh
cargo build --offline --locked --jobs 1 \
  --manifest-path native/service/Cargo.toml --example bazel-evidence
```

Pass the standalone Bazel path, workspace root, previous URL, destination
URL, target, and one or more paths relative to `bazel-bin`. For example:

```sh
native/service/target/debug/examples/bazel-evidence migrate \
  /absolute/path/to/bazel /absolute/path/to/workspace \
  grpc://127.0.0.1:19000 grpc://127.0.0.1:19092 \
  //app:bundle app/bundle.txt
```

The four phases each use a fresh, independent output base.

| Phase | Endpoint | Required observation |
| --- | --- | --- |
| Previous | Existing cache with uploads disabled | All recorded spawns are remote hits. |
| Seed | New cache with cache hits disabled and synchronous uploads enabled | All recorded spawns execute locally from the workspace. |
| Warm | New cache with uploads disabled | All recorded spawns are remote hits. |
| Rollback | Existing cache with uploads disabled | All recorded spawns are remote hits again. |

Every phase must succeed with the same recorded action identities. The
runner streams SHA-256 over each selected file, checks its exact size
and recorded producer digest, and compares these receipts to the
previous-cache build. The exit-zero JSON receipt contains outcome counts
and the selected output digests in argument order. Logs and output bases
are held in private temporary storage and removed after the run. Expect
up to eight selected files, 128 MiB per file, 256 MiB of selected output
bytes per phase and at most 1,024 spawn records per execution log. The
parser accepts up to 4 MiB per log. Bazel can write more between size
checks. Budget temporary storage separately for logs, Bazel's installation
and four output trees.

A successful rehearsal lets you point only the canary's next builds at
the new URL. Expand scope after each target or workload passes its own
check. If the new endpoint fails or serves unexpected results, restore
the prior URL for that canary. The runner sends no uploads to the
previous endpoint and does not change client configuration. A failed
seed can leave valid entries at the destination. Keep its state and
rerun from fresh output bases after diagnosing the failure.

This exercises the selected target and files. It does not copy cache
databases or metadata, populate untouched targets, copy new entries
back to the previous endpoint, or verify every physical replica.
Different flags or toolchains may generate different cache keys.
For an output mismatch or an unexpected action outcome, use the
[cache diagnosis guide](CACHE_DIAGNOSIS.md) with locally collected logs.

## Save partial progress

Pass `--evidence PATH` immediately after `migrate` to create a private JSON
Lines file. Choose a new filename outside the workspace and both stores.
The normal stdout receipt is unchanged and is emitted only after a
successful run.

The first record, `forge-bazel-migration-evidence-v1`, declares the four
planned builds and selected file count. Each attempted phase records its
start, the Bazel exit if observed, and its validation result. A successful
Bazel seed can have a failed comparison. That row retains its observed
local execution and verified file count. Counts are null when validated
evidence is unavailable. No later phase is attempted after an error.

A terminal record describes the migration after scratch cleanup. After a
process interruption, retain complete lines and treat any missing exit,
result or terminal record as unknown. An unterminated final line is
incomplete. Use the wrapper's exit status separately when qualifying a
run. The evidence file omits paths, output digests and command details.
Each complete line is synced for process-interruption recovery. This is
not a power-loss guarantee for a newly created evidence file.

## Run the plain Linux guest acceptance

Stage the matching normal Linux `forge-service` and `bazel-evidence`
executables, a standalone Bazel 7.6.1, and the checked-in guest script.
Use Bash, GNU command-line tools, util-linux `setsid`, procfs and a
private writable evidence volume with at least 2 GiB free. The guest
needs neither a compiler nor an external network connection.

```sh
bash native/service/examples/bazel-evidence/migration/run.sh \
  /absolute/path/to/forge-service /absolute/path/to/bazel-evidence \
  /absolute/path/to/bazel /absolute/path/to/private/evidence
```

Two independent owners bind different loopback ports. The fixture
explicitly seeds the previous cache, then requires two recorded local
actions at the destination seed and two remote hits in each read-only
phase, including rollback. The output digests are checked against
independently constructed bytes. An intentionally changed, undeclared
input makes a separate seed produce different bytes. The script
requires a failed comparison after the successful build, no subsequent
warm or rollback phase, and an independent read-only hit returning the
changed bytes from the destination.

Expect exit zero and `FORGE_BAZEL_MIGRATION_PASS`. The script compares
the original payload and index hashes and change metadata during the
same serving process, then checks the original payload again after
shutdown. Keep the printed evidence directory with the positive
`migration.jsonl`, the negative `drift.jsonl`, and the separate
`fixture.jsonl` verdict.

On Linux, Ctrl-C or SIGTERM cancels the migration. For an active build,
the runner first interrupts Bazel and allows up to four seconds for Bazel
to cancel local actions. It then stops the remaining process group, waits
up to five seconds to reap the leader and removes the private scratch tree.
A detached action that ignores Bazel's cancellation can survive a forced
stop. Run trusted targets in an isolated job. Cancellation exits with an error.
Work already acknowledged by the destination remains there, and the
optional evidence file is retained. Synchronous filesystem operations
can delay cleanup. SIGKILL bypasses this cleanup.
