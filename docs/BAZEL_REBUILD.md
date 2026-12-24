# Bazel recovery after mirror replacement

From the repository root on Linux with Python 3 and Bazel 7.6.1 on PATH, build the locked release and run the fixture.

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml
python3 test/bazel/rebuild.py native/service/target/release/forge-service
```

The fixture uses synthetic sources, loopback listeners and temporary stores. It starts two shards with three owners each. The router requires three write acknowledgements. Each Bazel phase uses a fresh output base, ignores rc files, downloads all outputs and checks their bytes and per-action execution logs. The two outputs per app are a bundle and its byte count. Use `--jobs=1` for the serialized configuration.

| Bazel phase | Remote hits | Local executions |
| --- | ---: | ---: |
| Cold on generation 1 | 0 | 6 |
| Warm on generation 1 | 6 | 0 |
| Warm after losing the first owner | 6 | 0 |
| Warm with the replacement as the only owner of the affected shard | 6 | 0 |
| Edit the admin source after restoring all owners | 4 | 2 |
| Warm with the edited source | 6 | 0 |

The initial placement sends five of the six outputs to shard 0. The fixture verifies this by hashing the cold outputs independently. It kills the first owner of shard 0, checks the missing endpoint in [cluster health](HEALTH.md), and replays the warm build through the surviving copies.

For [offline mirror replacement](VERIFICATION.md#replacing-a-mirror), the fixture stops the router and the two surviving owners of shard 0. It rebuilds onto a new empty directory using those two survivor directories, while shard 1 stays online. The command must publish generation 2 and report copying at least the five known outputs. A pinned health probe must reject the retired directory when it briefly returns at the original port. A second probe must accept the replacement on that same port and see every owner in generation 2.

To force the rebuilt copies to serve traffic, the fixture takes both original survivors of shard 0 offline during a fresh warm replay. All five affected outputs must be remote hits with correct bytes from the only available owner of that shard. It then restores the survivors, checks every pin again, and reopens the router on its original action directory. The final edit produces two new outputs assigned to shard 0. The next clean warm build confirms that the strict router published and can retrieve the edited results.

Run the offline regression suite without Bazel or a Forge binary.

```sh
python3 -m unittest discover -s test/bazel -p 'test_rebuild.py' -v
```

The offline suite uses disposable child processes and simulated Bazel and operator commands. The real fixture checks single-host recovery of a small, known corpus. It does not measure rebuild duration or establish recovery after power loss, multi-host loss or loss of the action store.
