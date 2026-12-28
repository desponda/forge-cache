# Disposable one-copy cache with Bazel

Run in an isolated unprivileged Linux environment with Bash 4.4 or later,
GNU coreutils, procfs, a prebuilt `forge-service` containing
`disposable-init` and `disposable-router`, and standalone Bazel 7.6.1.
Supply an existing owned scratch directory with at least 1 GiB free.
The trial uses five consecutive free IPv4 loopback ports starting at
19000 by default. Pass a different base port as the fourth argument.

```sh
bash test/disposable-cache/run.sh \
  /absolute/path/to/forge-service /absolute/path/to/bazel /absolute/private/scratch
```

The harness prepares four pinned standard stores and enrolls an empty local
action authority. Each of two genrules produces two files. The four output
digests map to four different owners, so each action spans two owners. Before
running Bazel, the harness recomputes each digest and checks its slot against
the one-copy placement formula. It uses a cache-only connection with local
execution on a miss, repository downloading disabled, and a fresh output base
for every build. The seed and combined outage builds enable uploads.

| Phase | Required outcome |
| --- | --- |
| Seed | Both actions execute locally and produce the expected bytes. |
| Warm | Both actions hit the remote cache. |
| Owner 0 stopped | The router reopens while owner 0's port is confirmed closed. The affected action executes locally in a fresh base. The unaffected action hits remotely in its own fresh base. |
| Owner 0 still stopped, uploads enabled | In one build the affected action executes locally and the other hits remotely. Bazel must finish with a warning for the uncacheable upload. The rejected digests must include the affected output and all must map to owner 0. |
| Owner 0 restored | The owner strictly reopens its original store at the same port. Both actions hit remotely through the same router, with uploads disabled. |

Every phase checks output lengths and SHA-256 digests. The evidence directory
retains Bazel execution logs, `forge-service explain` reports, owner pins and
store identities, output digest tables and process logs. The pass marker follows
clean shutdown of all trial listeners. The trial stops only the processes it
starts and preserves its private scratch directory.

Bazel's execution logs establish the local execution and remote hits. They do
not expose the exact ActionCache lookup status. The read-only outage builds reject cache or
RPC warnings. The mixed read/write build requires the expected failed uploads. Use the protocol
tests for exact lookup and write statuses.

## Replace an owner and cold-start the launcher

Use the same unprivileged Linux prerequisites with `flock`, `ss` and procfs.
The base port defaults to 19000. The test uses five consecutive ports and
a new private directory on every invocation. Leave the fixture directory
intact until you have reviewed the receipts.

```sh
bash test/disposable-cache/run.sh --replace "$FORGE" "$BAZEL" "$SCRATCH"
```

The launcher starts four stores and a router. Two actions first run locally,
then both must hit. After shutdown, the trial moves the original slot 0
aside and checks that resume refuses its blank substitute. It separately
prepares a fresh identity, activates it on the original port, and checks
the complete v2 manifest and strict capacity report. The affected action
must execute on a read-only miss. Enabling uploads then requires one
local execution and one hit. After an exact retry and a full restart
both actions must hit with identical bytes. The trial requires five
fresh output bases and the final `FORGE_DISPOSABLE_REPLACE_PASS` marker.

This models a lost volume with a preserved directory. It cannot establish
device failure behavior, an uninterrupted router, or independent-host
availability.

Check the fixture and its refusal cases without starting Bazel or Forge.

```sh
bash test/disposable-cache/test.sh
bash test/disposable-cache/test-start.sh
```

## Replace a disk and grow twice

From the checkout, run the [launcher](../../docs/TRY_ROLLING.md) or supply
a prebuilt service, Bazel 7.6.1, nine free ports and private empty scratch.

```sh
bash test/disposable-cache/rolling.sh --with-growth \
  /absolute/forge-service /absolute/bazel /absolute/scratch/empty
```

The growth fixture starts with two CAS stores. It replaces a failed
store, adds a third and publishes two files there. After adding the
fourth it reopens both frontends and all active stores. Both frontends
must serve all three actions. Use `--with-growth` alone. The traffic,
outage upload and device accounting trials use a different layout.

## Rolling replacement with foreground traffic

Use a prebuilt `quorum-probe` from the service checkout and a private empty
directory on a separately mounted, writable block-backed filesystem. Keep the
original stores and evidence in a different empty scratch filesystem. The drill
uses nine consecutive free loopback ports. It leaves both volumes intact.

```sh
bash test/disposable-cache/rolling.sh --with-uploads \
  --with-traffic /absolute/quorum-probe /absolute/candidate-volume/empty \
  /absolute/forge-service /absolute/bazel /absolute/original-scratch/empty
bash test/disposable-cache/test-rolling-traffic.sh
```

Omit `--with-uploads` to disable uploads during the outage builds. The refill
still uploads after promotion. The traffic mode pins a separate fixture on a
surviving CAS slot. Each edge repeatedly verifies that record, its three blobs
and their bytes with no application retries. The trial requires successful
samples while both edges are prepared, while only one is active, and after both
are active. Each lane must complete a probe with the same live Bazel child at
both boundaries during the healthy outage build and during refill.

Inspect `traffic/` under the printed evidence root for per-edge samples,
Bazel boundaries, volume identities and summaries. A failed probe retains its
receipt and error. The trial demonstrates sampled service for the surviving
record and verifies the affected Bazel outputs after replacement. The
intentional edge restart runs after the foreground readers stop.

### Pod-bound cycle owner loss with real Bazel

On unprivileged Linux, use the existing standalone Bazel 7.6.1 binary, a
cycle-capable service built from this tree and an existing empty scratch
directory with at least 1 GiB free. Reserve nine consecutive loopback ports
starting at the supplied base port.

```sh
timeout -k 75s 300s bash test/disposable-cache/rolling.sh --with-pod-cycle \
    "$FORGE" "$BAZEL" "$SCRATCH" "$BASE_PORT"
```

The replay uses four initial CAS slots so that the existing independent
digest witnesses still identify the exact affected and surviving outputs.
It requires eight fresh Bazel output bases, checks execution-log action
identity and outcome for each build, and verifies exact output sizes and
digests. It checks same UID reopen, rejects wrong identities before
readiness, kills one owner, proves a surviving hit and an affected local
build, then enrolls a fresh owner, refills it and checks exact outputs after
strict replacement-owner and cold edge reopen.
The lost store is retained and its binding, index and segment are checked
for changes after the crash. The success marker follows service teardown.

The Bazel JVM heap is 384 MiB with one action job, a 128 MiB per-file
limit and a 90-second per-build deadline. Each cycle owner has sealed
limits of 1 MiB, 128 objects and 256 parts. The replay samples allocated
scratch after each build and refuses a checkpoint above 512 MiB. That is
a checkpoint limit, with no claim about transient peak usage. Use dedicated
bounded scratch if a hard aggregate limit is needed. Synthetic UIDs and
local processes exercise the startup and client paths. Kubernetes
scheduling, volume loss and the Service network require a separate trial.
