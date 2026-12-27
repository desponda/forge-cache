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
