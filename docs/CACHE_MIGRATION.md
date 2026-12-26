# Warm a new Bazel cache beside an existing cache

Move one target at a time. Keep the existing cache running and retain
the current client configuration. Provision the new service with its
own cache root, owner stores, and catalog if applicable. Use two distinct
loopback endpoints on the trusted Linux host. Two listeners backed by the
same stores are insufficient. For a new service, use the appropriate
[local or team deployment](CHOOSE_A_CACHE.md).

Use an installed standalone Bazel 7.6.1 and a trusted, quiescent
workspace with a `WORKSPACE` or `WORKSPACE.bazel` file. Choose one
cacheable target that already hits on the existing cache and builds with
the default configuration, the system toolchain, and local dependencies.
The runner ignores Bazel RC files, disables repository downloads and
Bzlmod, and starts a separate batch invocation for each phase. Use an offline host
for a self-contained rehearsal. Treat build and repository rules as
trusted code.

## Qualify a canary and rehearse rollback

From the repository root on Linux, build the runner with Cargo, Rust 1.89
or newer, a native C toolchain and the locked dependencies already cached.
You can [rehearse with disposable stores](#run-the-plain-linux-guest-acceptance)
before using a project cache.

```sh
host=$(rustc -vV | sed -n 's/^host: //p')
test -n "$host" && cargo build --offline --locked --jobs 1 \
  --manifest-path native/service/Cargo.toml --example bazel-evidence \
  --target "$host" --target-dir "$PWD/native/service/target"
```

Pass the standalone Bazel binary, workspace root, two different
`grpc://127.0.0.1:PORT` URLs with ports from 1 to 65535 and no leading
zeros, an absolute target label, and paths relative to `bazel-bin`. Select
distinct regular files and omit symlinks, `.` and `..`. Quote paths with
spaces.

```sh
"native/service/target/$host/debug/examples/bazel-evidence" migrate \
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
and the selected output digests in argument order. Each invocation
creates its own scratch directory in the system temporary directory.
Set `TMPDIR` to an existing writable directory with room for Bazel's
installation and four output trees.
The runner removes its scratch tree before reporting success. Limits
are eight selected files, 128 MiB per file, 256 MiB of selected output
bytes per phase and at most 1,024 spawn records per execution log. The
parser accepts up to 4 MiB per log. Bazel can write more between size
checks. Budget temporary storage separately for logs and output trees.
The version check, each build and each output-path lookup have deadlines
of 10, 120 and 30 seconds respectively.

Treat `Previous` → `Seed` → `Warm` as the three canary stages: establish
the source result, seed only the new shadow from the chosen workspace, then
prove shadow hits with uploads disabled. The runner's fourth `Rollback`
phase is a route-back check, not a dual-write phase. Dual writes and cache
merging are unsupported. The source stays running and its URL remains the
rollback target; the shadow receives only seed writes. Do not copy live
cache files or point both services at the same stores.

The rollback phase verifies a fresh build against the previous URL.
After a successful rehearsal, change only the canary's client settings
to point at the new URL. If a later build fails or serves unexpected
results, restore the prior URL for that canary. The runner leaves client
settings alone and disables uploads to the previous endpoint. The
previous service and its other clients may still change its stores. Restoring
the old URL does not merge shadow-only writes into the source cache. Keep both
roots intact; a candidate-only result may need local execution after rollback.

On a nonzero exit, read stderr and the last completed phase in the
optional evidence file. The runner attempts scratch cleanup on failure.
A failed seed can leave valid entries at the destination. Keep its state
and rerun with a fresh evidence filename after diagnosing the failure.

## Compare a canary's measured cost

The migration receipt proves selected build outcomes and file bytes; it
does not contain spend. For matched source and canary windows, record the
same corpus, client profile, acknowledgement count and currency, and use
equal-duration windows in two `forge-economics-input-v1` files. Include all
successful builds and failed attempts, actual cache spend and worker spend
for each whole window, plus measured device bytes when available. The economics
command analyzes those inputs; it does not collect billing or infer spend
from cache hits. See the [input contract and counter meanings](CACHE_COST.md).

```sh
forge-service economics source-window.json
forge-service economics canary-window.json
forge-service economics compare source-window.json canary-window.json --json
```

Review total actual spend and cost per successful build together; a lower
per-build value does not mean lower total spend if build volume or failures
changed. Do not compare unmatched durations, workloads, currencies or
acknowledgement counts. If actual totals or successful-build counts are
missing, keep the comparison unknown. The report's compute-avoided estimate
is separate and does not reduce actual spend.

This exercises the selected target and files. It does not copy cache
databases or metadata, populate untouched targets, copy new entries
back to the previous endpoint, or verify every physical replica.
Different flags or toolchains may generate different cache keys.

For a bounded 13-action workspace rehearsal that seeds only one target and
checks a closed destination plus route-back, see the
[partial workspace migration guide](../test/team-workspace/MIGRATION.md).
A Linux guest recorded 13 source hits, 4 destination hits plus 9 local
executions, 13 local actions while the listener was down and 13 hits on
rollback. Each successful phase matched the cold action digests and output
bytes. The source and destination were disposable, isolated stores.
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

From a local clone on a trusted Linux host, use the build prerequisites
above, standalone Linux Bazel 7.6.1, Bash, GNU command-line tools,
util-linux `setsid`, procfs, and an existing writable scratch directory
with at least 2 GiB free. Replace the two paths in the first line and run
from the repository root.

```sh
bash -e -s -- /absolute/path/to/bazel /absolute/path/to/writable/scratch <<'SH'
target="$PWD/native/service/target"
host=$(rustc -vV | sed -n 's/^host: //p')
test -n "$host"
scratch=$(realpath -e -- "$2")
test -d "$scratch" && test -w "$scratch" || exit 1
cargo build --offline --locked --jobs 1 \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  --example bazel-evidence --target "$host" --target-dir "$target"
umask 077
evidence=$(mktemp -d -- "$scratch/forge-cache-canary.XXXXXXXX")
bash native/service/examples/bazel-evidence/migration/run.sh \
  "$target/$host/debug/forge-service" "$target/$host/debug/examples/bazel-evidence" \
  "$1" "$evidence"
SH
```

In a guest without a compiler, stage the matching normal Linux binaries
and invoke the same script with their absolute paths, the absolute
Bazel binary path, and an existing private evidence directory you own.

The script creates a fresh workspace and two disposable stores under
the evidence directory. It lets Linux select the loopback ports and
uses the printed readiness addresses. It seeds the previous cache, then
requires two recorded local actions at the destination seed and two
remote hits in each read-only phase, including rollback. The script
checks the output digests against independently constructed bytes. An intentionally
changed, undeclared input makes a separate seed produce different bytes. The script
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
