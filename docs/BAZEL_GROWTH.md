# Bazel replay across weighted growth

From the repository root on Linux with Python 3 and Bazel 7.6.1 on PATH, build the locked release and run the fixture.

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml
python3 test/bazel/check.py native/service/target/release/forge-service --weighted-growth
```

This mode uses synthetic inputs, loopback listeners and one temporary Bazel workspace. Each build starts in batch mode with a fresh output base, ignores Bazel rc files and downloads all output bytes. There is no Bazel disk cache or repository download. The fixture checks the runner and cache-hit flag for each bundle and source index, then checks all six outputs byte for byte. Use `--jobs=1` to run the serialized configuration.

| Phase | Remote hits | Local executions |
| --- | ---: | ---: |
| Cold on two shards | 0 | 6 |
| Warm on two shards | 6 | 0 |
| Warm after growth with a new-shard owner stopped | 6 | 0 |
| Edit the admin input while that owner is stopped | 4 | 2 |
| Warm with the edited input and the owner still stopped | 6 | 0 |
| Warm after restarting that owner | 6 | 0 |

The initial router requires all three acknowledgements. After the first warm build, the fixture stops the router and its six owners, then appends a fresh group with weight 2 using the offline `grow` command. It checks that at least two objects moved and that generation 2 reports the expected ordered ports and partition counts of 16,384, 16,384 and 32,768. It starts all nine owners and the router on their assigned ports, then kills one owner of the added group. The expanded router uses `FORGE_MIRROR_ACKS=2` and stays up during this owner outage and restart.

For the 1:1 to 1:1:2 transition, the initial admin and isolated bundles occupy buckets 27,382 and 63,844. Both move from group 0 to group 2. The shop bundle stays in group 1 at bucket 6,131. These expectations follow from hashing the fixture bytes and ranking the 16-bit partitions as described in the [placement decision](decisions/0008-weighted-growth.md).

The first degraded replay reports aggregate ByteStream origin attempts, batch hits and verified batch bytes from the two surviving new owners. It rejects counter regressions on either owner and requires at least two validation origins plus enough further origin attempts or verified batch hits and bytes for both moved bundles. Origin attempts include router action validation, failed loads and retries. Bazel's execution logs and exact output bytes in the current output base verify remote cache hits and materialization.

The outage edit puts the new admin bundle and its byte count in buckets 15,215 and 15,983, both assigned to group 2. The edit must execute exactly those two actions, and the next clean replay must fetch all six results remotely. Both edited outputs have new digests. After restarting the stopped owner on its original directory and gRPC port, the fixture polls that owner's loopback inventory for up to 15 seconds. One inventory snapshot must contain CAS rows with the exact digest and size of both edited files. The router stays up, and this direct check completes before the next Bazel invocation. The final clean replay must still hit all six.

The fixture checks local availability across offline growth and a storage process outage. The final inventory check observes automatic repair of the two edited CAS entries on the returning replica. It checks committed metadata for those entries. Full payload reads from the returning replica, remaining repair debt and downtime require separate evidence. See [weighted growth](VERIFICATION.md#weighted-growth) and [rolling owner restarts](VERIFICATION.md#rolling-owner-restarts) for the lower-level migration and direct replica checks.

Run the offline harness regressions without Bazel or a Forge binary.

```sh
python3 -m unittest discover -s test/bazel -v
```

The offline suite starts disposable child processes and simulates Bazel, maintenance, metrics and inventory responses. It checks operation order, cache evidence, aggregate counter behavior and repair refusals for missing rows, wrong sizes and mismatched snapshots. The real Bazel replay still runs separately on Linux.
