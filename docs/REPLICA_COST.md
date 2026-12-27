# What does another copy cost?

For a replicated group every distinct blob is assigned to three owner
stores. An action that refers to a blob does not copy it again. The
two-acknowledgement policy can defer one write until repair. It still
targets three copies. Use the [capacity calculator](PRODUCTION.md#capacity-planning)
to model one, two or three copies of a fixed number of unique bytes.
Two copies here are a sizing scenario. The calculator cannot change policy.

The [Bazel build trial](BAZEL_BUILD_COST.md) includes the action store
and reports cold, warm, edited and restarted builds against one disk.
Use it to attribute writes and busy time to a completed build. The trial
below isolates the owner side of a fixed upload.

## Observed storage work

Four fresh Linux ARM64 guests ran the same 64-object, 20 MiB corpus in
one, three, three, one order. The table sums only the active storage
devices from immediately before seed through a final filesystem sync.
Each device had a dedicated 512 MiB ext4 filesystem mounted with
`noatime`. The router, local action store, executables and logs were
outside the measured devices. All stores used the same standard profile
and strict reopen. Neither arm ran a metadata quorum, router RAM cache
or background repair.

| Owner disks | Write completions | Bytes written | Flush completions | Sum of device busy ms | Seed RPC time, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 191 | 21,475,328 | 62 | 233 | 319.540 |
| 3 | 573 | 64,425,984 | 186 | 726 | 935.377 |
| 3 | 573 | 64,425,984 | 186 | 723 | 967.373 |
| 1 | 191 | 21,475,328 | 62 | 245 | 328.360 |

The separate pre-drain samples recorded 187 writes and 61 flushes with
one copy, 561 and 183 with three. The three-copy batch path contacted
owners serially. RPC times exclude presence preflight and sync. Busy
milliseconds are summed across disks, so parallel work can count more
than once. The short sample does not establish sustained throughput,
operations per second, physical SSD activity or a cloud price.

Each owner held exactly 20,129,963 segment bytes after deduplication.
Allocated blocks accounted for 20,131,840 payload bytes and 696,320
index bytes per owner. The warm pass, four duplicate submissions and
four more read passes added zero written sectors. Their explicit drains
still generated three additional flush completions per disk. All four
read-pass windows took 176–193 ms each across the four trials. All
owners independently served the exact corpus after a process restart.
The kernel page cache remained warm.

The measured reduction for this fixture is two thirds of owner writes
and flushes. Rebuilding lost outputs, routing overhead, action metadata,
network traffic, platform billing and lost availability are outside the
measurement. Compare total cost per successful build with representative
rebuilds before making a deployment choice.

## Reproduce

Use service source `75034f0d12a523293d6f649e8d7bf8b9de1a46f5` for both
arms. That revision includes the separate one-copy implementation.
The original release-mode probe was built from
`c8623905c8c81b05548d27c495469f1e0de8505f` using the locked dependencies.
The current probe has the same workload. Build both with a Linux
musl target, using separate checkouts for the two revisions.

```sh
cargo build --release --locked --offline --manifest-path native/service/Cargo.toml \
  --target aarch64-unknown-linux-musl --example replica-cost
```

Use the same command with `--bin forge-service` in the service checkout.
Set `service` and `probe` to the absolute paths of these binaries.
Use one new empty owner directory per measured device and a fresh
authority directory on a different filesystem. Set `owner`, `port` and
`authority` to those paths and port numbers. Start each owner in a
separate terminal, using 19101 for one copy or 19101 through 19103 for
three. Use an isolated host with free loopback ports.

```sh
"$service" prepare-member "$owner"
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 "$service" "$owner" "$port"
```

For the one-copy arm, run these commands in a separate terminal.

```sh
"$service" disposable-init "$authority" 19101
"$service" disposable-router "$authority" 19000
```

For the three-copy arm use the standard local router and fresh paths.

```sh
"$service" cluster "$authority" 19000 19101,19102,19103
```

After readiness, run `sync -f "$owner"` on each measured filesystem.
Save its whole-device `/sys/class/block/DEVICE/stat` and
`stat -c '%s %b' "$owner/payload.v1.seg" "$owner/index.v1.redb"`.
Require empty segments. Run each phase in order. Save the complete JSON,
sample those files again immediately at completion and again after the
same filesystem syncs. Keep all evidence off the measured devices.

```sh
"$probe" 19000 seed
"$probe" 19000 warm
"$probe" 19000 duplicate
"$probe" 19000 reads
```

Require every command to exit successfully, the same corpus hash in all
phases, and 64, 64, 4 and 256 completed items respectively. The corpus
hash is `570d8cab3d955266c03b7066831ee1e98d38b6e550cb1a444946ca9462e03182`.
Stop the router first, then the owners. Restart each owner against the
same store with the two settings above and no preparation step.
Run `"$probe" "$port" warm` directly on every owner and require 64 exact
reads. Preserve failures when comparing arms.

Subtract the same device's initial counters from the chosen end sample
before summing. Linux fields 5, 7, 10 and 16 count completed writes,
512-byte sectors written, busy milliseconds and completed flushes.
Report missing fields as unknown. For allocation multiply `%b` by 512.
Do not use file length as a device write measurement.
