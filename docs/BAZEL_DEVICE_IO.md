# Device I/O during the disposable-owner Bazel trial

The optional capture measures guest block-device activity around each of the
12 Bazel invocations in the [disposable-owner trial](../test/guest/disposable-owner/README.md).
It uses the same workload, device loss, replacement, and strict reopen checks.
Run it on the five filesystems in that guide with the external supervisor
already arranged. Set `FORGE_BUILD_IO=1` for the runner. Leave it unset for
the original run without capture.

From the repository root, with the absolute paths from the trial guide:

```sh
FORGE_BUILD_IO=1 timeout --signal=TERM --kill-after=25s 750s \
  ./test/guest/disposable-owner/run.sh --disposable \
  "$forge" "$bazel" "$etcd" "$etcdctl" \
  "$stable" "$owner1" "$owner2" "$owner3" "$spare"
```

The runner prints its evidence directory under `STABLE`. Keep the process exit
status, the supervisor's volume withdrawal record, and the evidence directory.
For a successful run, use the following command from the repository root
with the matching source and locally cached Rust dependencies:

```sh
cargo run --manifest-path native/service/Cargo.toml --locked --offline \
  --example build-io -- /absolute/path/to/evidence/build-io.tsv
```

The example reads the saved capture and emits JSON. Both the runner's
successful exit and a complete capture are required. Keep partial captures
for diagnosis. The decoder rejects incomplete evidence.

## What is sampled

Each phase has a before and an after snapshot around its Bazel invocation.
The rows refer to pinned guest block-device IDs. A slot identifies a
volume throughout the drill, even when a different volume takes over
an owner's serving address.

| Slot | Volume |
| --- | --- |
| 0 | Stable evidence, Bazel state, voter stores, and router and coordinator scratch. Interpret this shared device separately. |
| 1 | Original owner 1. |
| 2 | Original owner 2, the volume withdrawn during the drill. |
| 3 | Original owner 3. |
| 4 | Spare, later used by the replacement serving at owner 2's address. |

| Slots sampled | Bazel phases in capture order |
| --- | --- |
| 0, 1, 2, 3, 4 | `warmup`, `warm-hit` |
| 0, 1, 3, 4 | `published`, `outage-hit`, `during`, `during-hit`, `spare-warm`, `spare-fresh`, `spare-during`, `cold-hit`, `cold-during`, `cold-large` |

After loss, the capture skips slot 2 entirely. Its absence in later phases
represents a withdrawn volume. Slots 1 and 3 remain measurable while their
owner processes are stopped.

Despite the filename, `build-io.tsv` is ASCII with single spaces, LF line
endings, and no header. Each sample has the phase, `before` or `after`, slot,
pinned device `major:minor`, uptime in seconds with two decimal places,
and all 17 unsigned counters from that device's
`/sys/dev/block/MAJOR:MINOR/stat` row. Preserve the file as emitted.
There are 100 sample rows, then the exact terminal line:

```text
FORGE_DISPOSABLE_OWNER_PASS generation=2 builds=12 hits=9 repairs=0
```

## How to interpret a run

- Compare read and write completions, bytes and flushes for like phases
  and roles across complete runs. Data IOPS uses completed reads and
  writes over elapsed time. Linux block sectors count as 512 bytes.
  Report flushes separately. For rates, use the measured window and
  account for the hundredth-second clock resolution on short builds.
- Device counters include all activity in each window. Recovery can
  overlap a build, and delayed writes count where they land. Slot 0 also
  includes Bazel materialization, filesystem metadata and logs. I/O
  between windows falls outside this capture. Keep slot 0 separate
  when asking how much work the owners did.
- Compare the same workload, build phase, client concurrency, volume
  coverage and storage layer. Keep the raw capture, runner logs and
  guest configuration. Device counters can include background activity
  and work at a guest virtualization layer. They cannot establish
  process attribution, physical media writes, provider billing, or
  durability.
- Window averages can identify phases worth following up with a sustained
  load test. They leave peak IOPS, queue and latency percentiles, and the
  cause of write contention unresolved. Use [cache cost accounting](CACHE_COST.md)
  for measured spend and successful build counts from a matching scope.
  The device capture alone supplies no spend figure.
