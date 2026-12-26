# Cache Bazel directory outputs

Forge can cache a Bazel action whose declared directory output is described
by an REAPI `Tree` in CAS. Enable new directory action writes with
`FORGE_DIRECTORY_OUTPUTS=1` on the standalone owner that serves ActionCache
or on each writing action authority. The default is `0`. An upgraded
reader can serve previously committed Tree actions with the setting off.

## Run on Linux

Use trusted IPv4 loopback and a clean environment without inherited
`FORGE_*` settings. Build the service, then start a disposable supervised
cluster from the repository root. Choose unused local ports.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked \
  --manifest-path native/service/Cargo.toml --target-dir "$PWD/native/service/target" \
  --bin forge-service --example bazel-evidence || exit 1
service="$PWD/native/service/target/debug/forge-service"
umask 077
demo=$(mktemp -d /tmp/forge-tree.XXXXXXXX) || exit 1
FORGE_DIRECTORY_OUTPUTS=1 "$service" local-cluster "$demo" 19092 19101 19102 19103
```

Wait for readiness before pointing Bazel at
`--remote_cache=grpc://127.0.0.1:19092`. Keep the default three mirror
acknowledgements for this profile. The launcher passes the directory output
setting to the router. The storage owners receive normal CAS writes through
the router. [Launcher startup and restart](LOCAL_CLUSTER.md)

To verify on disposable stores independently of the running cluster, set
`BAZEL` to an existing standalone Bazel 7.6.1 binary. Restrict outbound
access to loopback. The runner supplies the opt-in and private per-phase
Bazel output bases.

```sh
service="$PWD/native/service/target/debug/forge-service"
replay="$PWD/native/service/target/debug/examples/bazel-evidence"
"$replay" run "$service" "${BAZEL:?set BAZEL to the absolute path of Bazel 7.6.1}" \
  --jobs=3 --tree-outputs
"$replay" run "$service" "$BAZEL" --jobs=3 --tree-shards
```

Both ARM64 Linux guest runs with Bazel 7.6.1 reported two local
executions and zero remote hits in control, cold and edit. Warm and strict
reopen had two remote hits and zero local executions. The fixture checks
nested file bytes, a zero-byte file, executable mode and downstream output.
The offline checks verified both versions of the descriptors and
their descendants. The single-group run checked all three mirrors. The
two-group run checked five distinct nonempty CAS objects before and after
strict reopen. Each check found all 15 assigned copies and no copies in
the 15 off-group positions. Both runs used one host. [Replay requirements](../native/service/examples/bazel-evidence/README.md#live-replay)

## Accepted results and placement

Upload the descriptor, its files, top-level files and any digested stdout or
stderr to CAS before updating the action. Forge authenticates the closure
before publishing the action and checks it again on lookup. Missing
dependencies refuse publication and make an existing action miss.
Corruption or unavailable storage can return a verification or availability
error. Keep previous acknowledged action records and recover their bytes
before treating availability as restored.

- Use SHA-256 and the default REAPI instance. Supply `tree_digest` for
  every output directory. With both `tree_digest` and
  `root_directory_digest`, upload the exact embedded Directory records
  to CAS as separate objects as well. Root-directory-only results are
  unsupported. A declared topological ordering is checked.
- Use canonical Tree and Directory encodings and distinct, sorted names
  within each file or directory list. Paths must be relative and
  nonoverlapping. A single directory with an empty path can represent the
  whole working directory when there are no separate file outputs.
  Executable files and empty directories are supported. Symlinks, node
  properties inside a Tree and inline output or log bytes are unsupported.
- An action allows up to 32 distinct Tree descriptors totaling 1 MiB,
  256 encoded directories per descriptor, 4,096 expanded tree entries
  across its outputs, and up to 4,096 unique CAS dependencies. The
  standard dependency budget is 64 MiB. A [large local authority](LARGE_CLUSTER.md#publish-and-read-action-results)
  permits 192 MiB total, 128 MiB per file and 64 MiB of distinct logs.
  The encoded action record is capped at 1 MiB.

The wire uses existing REAPI ActionCache, CAS and ByteStream messages.
Existing file-only clients keep their usual behavior. The directory replay
qualifies Bazel 7.6.1 and the supported Tree encoding.

In a local cluster the descriptor and each dependency route by their own
digest to the current pinned mirror group. Upload through the authority so
each dependency reaches its assigned group. The synthetic Linux tests
exercise a Tree and nested file on different groups, strict reopen with
one leaf owner absent, and an append followed by direct checks of relocated
copies. The quorum fixture also requires catalog receipts and live owner
verification, even when a reader's RAM cache holds the bytes. These checks
extend the one-group and two-group Bazel replays. The degraded-write
fixture also checks that a restored owner acquires the files and all
separately advertised directories after a two-copy acknowledgement.
Independent-host failure and real Bazel directory workloads with a shared
catalog remain unverified.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test action_directories
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test catalog_presence \
  quorum_directory_requires_receipts_and_live_owner_bytes
```

## Test binary compatibility

The ordinary test run skips the case that needs a second executable.
With the locked dependencies cached, run the following on Linux from the
repository root. The reference is the last verified main revision used in
this compatibility check. It predates directory support.

```sh
set -e
legacy=$(mktemp -d /tmp/forge-tree-legacy.XXXXXXXX)
git archive 4959014772d38e6c7c876d576e6b0d26b638127c | tar -x -C "$legacy"
cargo build --locked --offline --release --bin forge-service \
  --manifest-path "$legacy/native/service/Cargo.toml" --target-dir "$legacy/target"
FORGE_TEST_LEGACY_OWNER="$legacy/target/release/forge-service" \
  cargo test --offline --locked --manifest-path native/service/Cargo.toml \
    --test action_directories -- --ignored --exact \
    legacy::legacy_owner_refuses_strict_reopen_after_tree_publication
```

Require the earlier executable to read and publish a file-only result
before upgrade. After the first directory publication it must exit before
readiness. The current executable must still recover the acknowledged
actions and payloads. Keep the original volume intact if either check fails.

## Upgrade, restart and roll back

1. Before enabling writes, upgrade the owners, action authorities,
   readers and offline tools that can open or maintain the data. Preserve
   a consistent pre-enable backup of action and CAS stores and their
   placement or catalog metadata if binary rollback is required.
2. The first successful Tree action commit writes a checksummed,
   versioned action record with its sorted dependency list. In a local
   store it commits a persistent format marker in the redb member table
   in the same transaction as the action and its quota charge. Older
   binaries reject that store on reopen. Quorum actions use a versioned
   catalog row that older readers refuse. File-only records keep their
   original format and CAS blobs keep their normal layout.
3. Reopen using upgraded binaries and the original store paths, owner
   identities and committed placement. Use strict existing-store startup.
   Verify a clean-output-root Bazel hit and the output bytes before
   resuming writes. If a lookup loses a dependency, restore or repopulate
   it through the normal verified CAS path, or rebuild the action.
   [Volume recovery](VOLUME_RECOVERY.md)

   For the supervised demo, stop the launcher with Ctrl+C and wait for it
   to exit. Reuse the same `demo` and ports.

   ```sh
   FORGE_REQUIRE_EXISTING_STORE=1 FORGE_DIRECTORY_OUTPUTS=1 \
     "$service" local-cluster "$demo" 19092 19101 19102 19103
   ```

4. To stop new Tree publications, restart every writing authority with
   `FORGE_DIRECTORY_OUTPUTS=0`. Existing Tree records remain readable
   with upgraded binaries and the format marker stays in place. A binary
   downgrade requires restoring a consistent pre-enable backup or using
   a fresh empty cache. Keep the upgraded copy until verification is
   complete.
