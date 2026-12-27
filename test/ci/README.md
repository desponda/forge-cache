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

Run `bash test/ci/service-test.sh` for an offline regression using a
small real Cargo package. It checks the unsharded and sharded test
ledgers, ordinary example builds, doctests, nested libtest, required
binaries and failure propagation. It uses no service build.
