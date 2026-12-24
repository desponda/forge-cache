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

The first degraded replay checks the read counters on the two surviving new owners. Router action validation accounts for two ByteStream origin reads. The fixture also requires two more origin loads or successful CAS batch items with enough verified bytes for the downloads, allowing a mix of methods. It rejects counter regressions on either owner. The counters measure aggregate activity. The fixture checks that `bazel-bin` points into the current output base, then uses the exact bytes and execution logs to verify that Bazel materialized the expected cached files.

The outage edit puts the new admin bundle and its byte count in buckets 15,215 and 15,983, both assigned to group 2. The edit must execute exactly those two actions, and the next clean replay must fetch all six results remotely. After restarting the stopped owner on its original directory and port, another clean replay must still hit all six.

The fixture checks local availability across an offline placement change and a storage process outage. It does not measure downtime or establish that the returning replica has finished repair. See [weighted growth](VERIFICATION.md#weighted-growth) and [rolling owner restarts](VERIFICATION.md#rolling-owner-restarts) for the lower-level migration and direct replica checks.

Run the offline harness regressions without Bazel or a Forge binary.

```sh
python3 -m unittest discover -s test/bazel -v
```

The offline suite starts disposable child processes and simulates Bazel, maintenance and metrics responses. It checks the lifecycle, cache evidence and malformed or misleading observations. The real Bazel replay still runs separately on Linux.
