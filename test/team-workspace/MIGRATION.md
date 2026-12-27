# Rehearse a partial workspace migration

This Linux-only rehearsal starts two independent disposable Forge owners on
loopback and runs the 13-action workspace through a source, a partially seeded
destination, an unavailable-destination check, and a route-back check. It
does not move a cache database, merge catalogs, dual-write, or change client
configuration. Use synthetic workspace data and a trusted, offline host.

## Run

Use standalone Bazel 7.6.1, a native Linux Rust 1.89+ compiler with its
sysroot and C linker available on `/usr/bin:/bin`, and the matching
`forge-service` executable from this checkout. Bash and the usual GNU Linux
utilities are required. The runner accepts only absolute executable paths
and an existing, owned, non-symlink scratch directory with at least 2 GiB
free. It stages local sources and disables Bazel repository downloads.

Run the following command from the repository root.

```sh
test/team-workspace/migration.sh --disposable \
  /opt/tools/bazel \
  /opt/rust/bin/rustc \
  /opt/forge/bin/forge-service \
  /scratch
```

The runner creates a private `forge-workspace-migration.*` directory under
`/scratch`, launches separate source and destination owners, and retains the
directory on success or failure. Keep it for review. Each Bazel build uses
its own output base. Seed, canary, outage, and rollback builds have 75, 75,
45, and 75 second deadlines. The earlier reference fixture has its own
bounded phase deadlines.

## What the phases establish

The reference fixture first checks its 13-action cold, warm, edit, and repeat
builds and saves the exact input and output evidence. The migration runner
then restores the edited snapshot. It checks the staged build definitions,
sources, snapshots, run ID, and toolchain receipt against the pre-build
input manifest before and after each migration build.

| Phase | Cache route and expected action outcomes |
| --- | --- |
| Seed | New destination, `//:capacity`, cache reads off and uploads on. 0 remote hits, 4 local executions. |
| Canary | Same destination, `//:reports`, reads on and uploads off. 4 remote hits and 9 local executions. The hits must be the four seeded capacity actions. |
| Outage | Destination stopped and its port checked closed. `//:reports` is requested with local fallback enabled. The runner records whether it completed locally, failed after some local execution, or failed before a usable outcome report. |
| Rollback | Original source, `//:reports`, reads on and uploads off. 13 remote hits and 0 local executions. |

One ARM64 Linux guest with a disposable ext4 volume, Bazel 7.6.1 and
Rust 1.101.0 returned 13 source hits, 4 destination hits plus 9 local
executions, and 13 rollback hits. The closed-port build exited successfully
with 13 local executions. The action roster and output fingerprints matched. Each successful
phase now also requires the exact number of unique matching Bazel action
digests from the cold log, including size and algorithm. This single-host rehearsal leaves sustained migration with active
writers and cross-host routing untested.

The canary does not upload its nine locally executed actions. The script
fingerprints the destination before and after that read-only phase. The
source is fingerprinted before seeding and after rollback. These checks
support a route-back decision for this isolated fixture; they do not prove a
general cache copy, production workload coverage, physical replica health,
or an atomic migration of other clients' writes.

## Read the closed-port result

The outage phase proves the destination listener refuses a new connection,
then asks Bazel to build with the destination URL and local fallback enabled.
`outage-verdict.json` records `local-completed`,
`bazel-error-after-local-execution`, or `bazel-error`, along with the Bazel
exit code and observed local action count when available. Only
`local-completed` means this fixture finished all 13 actions locally.
Neither a connection refusal nor a successful local fallback is a cache hit
or proof that the destination data was served. A partial build log can show
some local work before Bazel reports the remote error. Timeout, interruption,
or an over-limit capture fails the rehearsal rather than counting as a
fallback result.

## Keep the evidence

The printed migration directory contains phase `.log`, `.json`, `.exit`,
`.seconds`, `.hashes`, and `.report` files where produced, the closed-port
probe and `outage-verdict.json`, separate `existing` and `destination` store
directories, and the staged reference workspace with its `base-cold`,
`base-warm`, `base-edit`, `base-repeat`, `base-seed`, `base-canary`,
`base-outage`, and `base-rollback` Bazel output bases. The workspace's
`evidence` directory holds the reference `cold.json`, `warm.json`, and
`warm.hashes` receipts. Inspect the recorded reports and exact output hashes
before using this as a canary decision. Do not reuse or combine these
disposable stores with a team cache. A failed run retains its state. Diagnose
it and use a fresh scratch run rather than assuming a partial seed was rolled
back.
