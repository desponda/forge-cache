# Bazel replay across weighted growth

From the repository root on Linux, use cached Cargo dependencies and an
installed standalone Bazel 7.6.1 binary. Set `BAZEL` to its path and
restrict the test environment to loopback.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example bazel-evidence
replay=native/service/target/release/examples/bazel-evidence
service=native/service/target/release/forge-service
"$replay" run "$service" "$BAZEL" --weighted-growth
"$replay" run "$service" "$BAZEL" --live-growth --jobs=3
"$replay" run "$service" "$BAZEL" --live-growth --jobs=1
```

Each run uses synthetic inputs, loopback listeners and its own
temporary Bazel workspace. Each build starts in batch mode with a
fresh output base, ignores Bazel rc files and downloads all output
bytes. The fixture checks the runner and cache-hit flag for each
bundle and source index, then verifies all six outputs byte for byte.
Three jobs is the default. Use `--jobs=1` for one Bazel job and one
remote connection per build. This setting controls build concurrency.

The fixture expects these results in each mode.

| Phase | Remote hits | Local executions |
| --- | ---: | ---: |
| Cold on two shards | 0 | 6 |
| Warm on two shards | 6 | 0 |
| Warm after growth with a new-shard owner stopped | 6 | 0 |
| Edit the admin input while that owner is stopped | 4 | 2 |
| Warm with the edited input and the owner still stopped | 6 | 0 |
| Warm after restarting that owner | 6 | 0 |
| Warm after strict reopen of the expanded fleet (live mode) | 6 | 0 |

## Offline weighted growth

The initial router requires all three acknowledgements. After the first warm build, the fixture stops the router and its six owners, then appends a fresh group with weight 2 using the offline `grow` command. It checks that at least two objects moved and that generation 2 reports the expected ordered ports and partition counts of 16,384, 16,384 and 32,768. It starts all nine owners and the router on their assigned ports, then kills one owner of the added group. The expanded router uses `FORGE_MIRROR_ACKS=2` and stays up during this owner outage and restart.

## Live growth and channel continuity

The live mode starts a two-ack router and inventory-enabled owners.
After the warm build, it adds three empty owners and invokes
`grow-live actions 1 2 P1,P2,P3` while the original router and six owners
keep serving. Growth and inspection must succeed, with generation 2,
the exact new placement, six audited actions and three replica writes
per moved object. The Bazel builds and the growth command run in
sequence. The connection spans the append, with reads issued at
checkpoints outside the copy.

A direct ByteStream client reads the moved `admin.bundle` from the
router before growth, immediately after activation and while the first
new owner is stopped. All three reads check the cold artifact's size
and SHA-256 on one HTTP/2 connection. The connector can open only one
socket, so reconnecting cannot satisfy this check. Each Bazel build
uses its own batch-mode invocation.

## Placement and recovery evidence

For the 1:1 to 1:1:2 transition, the initial admin and isolated bundles occupy buckets 27,382 and 63,844. Both move from group 0 to group 2. The shop bundle stays in group 1 at bucket 6,131. These expectations follow from hashing the fixture bytes and ranking the 16-bit partitions as described in the [placement decision](decisions/0008-weighted-growth.md).

Before the outage, direct ByteStream reads verify both cold moved
bundles on all three incoming owners. Live growth captures their identities
before activation and checks each identity again with every direct probe.
During the outage, the single-connection read must account for one new
ByteStream origin and no batch hits or bytes across the two surviving
incoming owners. No other client reads run in that interval.

The first degraded replay reports aggregate ByteStream origin attempts, batch hits and verified batch bytes from the two surviving new owners. It rejects counter regressions on either owner and requires at least two validation origins plus enough further origin attempts or verified batch hits and bytes for both moved bundles. Origin attempts include router action validation, failed loads and retries. Bazel's execution logs and exact output bytes in the current output base verify remote cache hits and materialization.

The outage edit puts the new admin bundle and its byte count in
buckets 15,215 and 15,983, both assigned to group 2. The edit must
execute exactly those two actions and produce new digests. The next
clean replay must fetch all six results remotely. After restarting
the stopped owner on its original directory and gRPC port, the fixture
polls its loopback inventory for up to 15 seconds. One snapshot must
contain CAS rows with the exact digest and size of both edited files.

Both modes then read the two edited payloads directly from the returning
owner, using the member ID captured before it stopped. They require the
verified output sizes and SHA-256 digests before the next warm build.
Live mode strictly reopens the nine owners on their committed ports
and repeats the direct reads before restarting the router. This keeps
background repair from masking a missing copy. It then reopens the
router and runs a final six-hit build. Direct checks of those
two repaired objects are separate from the aggregate read counters on
the destination owners. Repair backlog clearance, cutover under
sustained traffic and downtime require separate evidence. See
[weighted growth](VERIFICATION.md#weighted-growth)
and [rolling owner restarts](VERIFICATION.md#rolling-owner-restarts) for the
lower-level migration and direct replica checks.

For the separate single-owner storage replay, see the
[Bazel cost guide](../native/service/examples/bazel-evidence/COST.md).

Run the offline harness regressions without Bazel or a Forge binary.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example bazel-evidence
```

The offline suite covers cache evidence, phase expectations, growth reports,
aggregate counter behavior and inventory retries or refusals for missing
rows, wrong sizes and mismatched snapshots. It also exercises process
supervision with disposable children. Run the real Bazel replay separately
on Linux.
