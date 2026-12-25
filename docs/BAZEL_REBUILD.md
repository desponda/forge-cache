# Bazel recovery after mirror replacement

From the repository root on Linux, use cached Cargo dependencies and an
installed standalone Bazel 7.6.1 binary. Set `BAZEL` to its path and
restrict the test environment to loopback.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example bazel-evidence
native/service/target/release/examples/bazel-evidence run \
  native/service/target/release/forge-service "$BAZEL" --rebuild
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
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example bazel-evidence
```

The offline suite uses disposable child processes and synthetic build,
placement and health evidence. The historical Python replay
(`test/bazel/rebuild.py` in checkout `7372f1d`) and the Rust replay both
cover single-host recovery of a small, known corpus. Rebuild duration and
recovery after power loss, multi-host loss or loss of the action store
require separate trials.
