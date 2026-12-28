# Test the documented project quickstart

Run the offline launcher smoke test with local doubles.

```sh
sh test/try-forge/smoke.sh
```

The smoke test reads the fresh-cache command from the public README and
runs the settings, functions, seed, warm and rollback shell blocks from the first-build
guide. It checks the Bazel arguments and covers refusal on local fallback,
changed bytes, stale output links and reused output bases. A matching
internal file beside a remote hit still requires inventory confirmation.
The fixture also checks that the guide overrides conflicting `.bazelrc`
settings for the cache and output links. A stale `bazel-bin` link points
to matching bytes before the seed build.

For a real loopback run, use a disposable Linux checkout with GNU
command-line tools, Bash, util-linux `setsid`, the native toolchain
and a trusted standalone Bazel 7.6.1 binary. Leave ports 19092 and
19101–19103 free. Use an existing `TMPDIR` with at least 1 GiB free for
the Bazel fixture, plus space for Cargo. Populate the locked Cargo cache
first and set an absolute `CARGO_TARGET_DIR` to reuse a matching build.

```sh
sh test/try-forge/smoke.sh --real-quickstart /absolute/path/to/bazel
```

The real run starts the persistent cache with the README command in a
private home, copies the small bundle fixture from `test/bazel`, and uses
the launcher’s printed service path and inventory address. Cargo runs
offline and the fixture disables Bazel repository downloads. The real run
uses the same conflicting `.bazelrc` and stale output link. The
documented seed and upload-disabled warm build must produce the same
independently expected bundle. The real `explain` report must show one
local seed execution and one warm remote hit with zero executions. The
printed dashboard URL must show the bundle's exact digest, size and all
three indexed copies. The digest must be absent before seeding. The same
target also produces an independent file via Bazel's internal file-write
action. A second read-only build selecting that file must still report the
bundle hit and match the internal file's bytes, while its inventory page
must report no matching entry.

The harness stops its own launcher and checks that its listeners closed.
It runs the documented rollback with the endpoint cleared and verifies a
local rebuild with the same output bytes and no remote or disk hits.
On failure it keeps the bounded fixture and logs at the printed scratch
path. This covers a fresh local cache and clean shutdown on one host.
