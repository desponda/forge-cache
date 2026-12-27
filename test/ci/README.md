# Default service test shards

Run each `bash test/ci/service.sh N` once on Linux, with `N` from 1
through 10. Require all ten jobs for the default service test gate.
Use the job's ordinary Cargo settings and locked dependencies on every
runner. Each shard can build its own prerequisites. It needs Bash,
`jq`, `rustc` and Cargo.

The plan assigns whole default Cargo test targets. Cargo runs the
selected targets with `--show-output`, using the package's default
features and unchanged test harnesses. The same plan assigns each
ordinary example build to one shard, under Cargo's test profile.
One shard runs doctests. Cargo automatically builds the service
binaries needed by integration fixtures. Dependency and build-script
work may repeat across isolated runners. Feature-gated or unfamiliar
target layouts fail until their default selection is defined.

`service-times.tsv` records the largest reported runtime for each
default Cargo target across three hosted Linux runs. The planning
weights add warm compilation allowances of 12 s for the library,
22 s for the binary harness, 1 s per integration or example harness,
and 0.6 s per build-only example. A new test target gets a 5 s runtime
allowance until measured. The emitted estimate excludes rebuilding the
common dependency graph and is separate from the observed command
durations. Check the slowest actual shard before revising CI deadlines.

Run `bash test/ci/service-test.sh` for a regression using a
small real Cargo package. It checks the unsharded and sharded test
ledgers, ordinary example builds, doctests, nested libtest, required
binaries and failure propagation. It fetches the locked guard, then runs
offline and checks that the assigned shard refuses a custom harness
before its application runs. It uses no service build.

## Example tests

The default shards still build ordinary examples. A build alone does
not run a test harness. The Linux `examples` suite also runs each of
those harnesses with default features unless `guest-tools` owns it.
The guest lists in [examples.sh](examples.sh) drive both the guest
commands and the exclusion from this suite. Keep the filtered
`guest-load` refusal with its positive guest-lab run and keep both
feature selections of `quorum-growth-probe`. Cargo examples marked
`test = true` already run in the default shards. Only when such targets
exist does `service.sh` fetch and run the guard before dispatch, using
the same inventory for standalone and hosted calls. The planner rejects
stale or duplicate assignments and unsupported required features.

Cargo metadata omits `harness = false`, which would run the application
instead of its tests. The isolated Rust guard uses the `toml` parser
to reject custom harnesses before execution, including escaped keys.
The service and storage crates do not depend on it. Fetch its locked
dependencies once before running the offline checks below.

```sh
cargo fetch --locked --manifest-path test/ci/example-guard/Cargo.toml
```

New ordinary examples participate automatically. From the repo root,
print their default harness selection without compiling the service.

```sh
bash -euo pipefail -c 'source test/ci/examples.sh; cd native/service; example_plan'
```

Run `bash test/ci/examples-test.sh` for the offline Cargo fixture. It
checks new target discovery, failure propagation, guest separation and
invalid plans. The hosted `examples` job runs it before the real suite.
