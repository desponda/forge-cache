# Comparing direct-owner ByteStream trials

`large-trials` compares one to five pairs from the [direct-owner cost driver](STREAMED_OWNER_COST.md). It reads local files and emits one JSON report after validating every input. It runs no service, guest, or workload.

## Collect matched runs

Use the same driver build, case selection, guest configuration, kernel, storage and release settings for both service builds. Run the two arms sequentially on fresh disposable stores, with the same cache and device preparation. Alternate which arm runs first across pairs and keep the chronological order in the experiment notes. Preserve the complete output and the actual driver exit status for every run. The guest log must contain one workload header, all declared case rows and a single `FORGE_VM_EXIT=0` completion marker. Keep failed logs as evidence. A failed or partial trial blocks the comparison.

Pass baseline and candidate paths in that order for each chronological pair, regardless of execution order within the pair. On Linux, run from the repository root with cached Cargo dependencies.

```sh
CARGO_BUILD_JOBS=1 cargo run --offline --locked \
  --manifest-path native/service/Cargo.toml --example large-trials -- \
  baseline-1.log candidate-1.log baseline-2.log candidate-2.log > comparison.json
```

Each input is limited to 256 KiB and each line to 16 KiB. The reader requires distinct service hashes, stable hashes within each arm and a matching case selection, architecture, kernel and filesystem type across the reports. Repeated case measurements are rejected based on the parsed setup and phase timings, memory samples and process I/O counters. Changes to headers, block samples or unrecognized fields cannot make a repeated measurement count as a new trial. The seed, frame pattern, quotas, reopen mode and the four fixture digests are pinned to `streamed-owner-cost-v1`. The reader checks the phase order, logical bytes, range, timing and segment accounting. Only the unique write grows the segment. The duplicate and reopened replay each account for a full upload with zero growth. The range and strictly reopened full read must account for exactly the expected verified bytes. The driver emits the case row only after its actual acknowledgement, status, byte and strict-reopen checks finish. Record the driver hash, guest CPU and memory configuration, volume identity, cache preparation and run order separately. The receipt fingerprint cannot establish those facts or identify reused samples whose measured values have changed.

## Read the evidence

The saved comparison used these executable SHA-256 digests, checked
across all six staged driver directories and all three pairs of owners.

| Executable | SHA-256 |
| --- | --- |
| Driver | `df7f509e68bb31058986ec0b01e405451b81bae724157f2e8f1f9662ce3dd901` |
| Control | `c2768819456dec6adf1fca6dee9f995105a985d6f14a70378b218c035e47a9c5` |
| Candidate | `f23c1fc764c339e8c02f61db463c355b7d70fbbfbcf646b3e53bee5799eebff6` |

The launcher supplied run order, fresh virtual disks, memory and CPU
settings. The saved receipts cannot independently confirm those details,
boot identity or the signal that stopped the first owner. The current
supervisor requires a reaped SIGKILL before the strict reopen check.
Keep the earlier results as process cost and verified reopen evidence.

- Each pair contains both raw case results and signed candidate-minus-baseline deltas for phase elapsed time and available process I/O fields. Positive elapsed deltas are slower. Unavailable counters remain `null` and zero remains zero. A signed I/O delta below the JSON signed 64-bit range is rendered as a decimal string. The tool emits no comparison for mismatched inputs and uses no ratios.
- `logical_bytes` is the payload the driver sent or verified. `rchar` and `wchar` count bytes through process I/O calls. The task's `read_bytes`, `write_bytes` and `cancelled_write_bytes` are separate process counters. Keep all three and do not subtract cancellations to infer net writes. The report cannot attribute `rchar` to scratch, payload or index files. Use per-file tracing or an instrumented byte-count fixture for that claim.
- A pair must include a labeled guest disk window on both arms or neither. Each window uses one `FORGE_BLOCK_STAT_BEFORE=DEVICE` line before the workload header and one `FORGE_BLOCK_STAT_AFTER=DEVICE` line before the exit marker, after the final case. Each device name is followed by a space and the 17 counters from that dedicated device's Linux `/sys/class/block/DEVICE/stat`. Use the same device for both samples. The reader retains both rows and converts sector deltas to 512-byte units. The counters cover the whole guest device across the invocation, including starts and reopens. Report them separately from per-process and per-phase figures. They do not establish host device traffic or device amplification. Historical 17-number rows with no device label are retained as raw rows without conversion. Only labeled rows count toward the required device window.

An earlier unpaired capture recorded 402,653,184 process `rchar` bytes and zero process `read_bytes` on both 128 MiB upload phases. The duplicate grew the segment by zero bytes, while process `write_bytes` still advanced by 134,217,728. That capture provides one service arm and unlabeled guest block rows. It cannot establish an implementation delta or how the process reads were distributed across files.

## Reproduce the one-pass comparison

Build `forge-service` at both `cde988d` and `1bf7a11`. Build the driver once at `1bf7a11` and use that executable for both arms. Use cached dependencies and the same ARM64 Linux musl toolchain from each checkout.

```sh
# At both service revisions.
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --target aarch64-unknown-linux-musl \
  --manifest-path native/service/Cargo.toml --bin forge-service

# At 1bf7a11 only.
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --target aarch64-unknown-linux-musl \
  --manifest-path native/service/Cargo.toml --example streamed-owner-cost
```

Use a fresh guest and ext4 volume for each invocation. Run control and candidate for pair 1, candidate and control for pair 2, then control and candidate for pair 3. Set `DRIVER` and `FORGE_SERVICE` to the local executables, `TMPDIR` to the mounted scratch filesystem and `DEVICE` to its dedicated guest block device. Run all four cases in each invocation. If the guest harness emits the exit marker, let it supply the single marker.

```sh
export TMPDIR
printf 'FORGE_BLOCK_STAT_BEFORE=%s ' "$DEVICE"
cat "/sys/class/block/$DEVICE/stat" || exit 1
status=0
"$DRIVER" "$FORGE_SERVICE" || status=$?
sync || exit 1
printf 'FORGE_BLOCK_STAT_AFTER=%s ' "$DEVICE"
cat "/sys/class/block/$DEVICE/stat" || exit 1
printf 'FORGE_VM_EXIT=%s\n' "$status"
exit "$status"
```

Pass all six logs to `large-trials` in pair order, with control before candidate in the argument list. The samples bracket the entire four-case invocation and the final `sync`. The guest block device read exactly 28,672 bytes in all six runs. Guest write bytes and paired differences were:

| Pair | Control write bytes | Candidate write bytes | Candidate minus control |
| --- | ---: | ---: | ---: |
| 1 | 242,360,320 | 242,368,512 | +8,192 |
| 2 | 242,376,704 | 242,380,800 | +4,096 |
| 3 | 242,368,512 | 242,380,800 | +12,288 |
| Median [min, max] | 242,368,512 [242,360,320, 242,376,704] | 242,380,800 [242,368,512, 242,380,800] | +8,192 [+4,096, +12,288] |

The guest device shows no block-read reduction and slightly more guest block writes in each pair, even as the owner process reads fewer bytes through I/O calls. The device samples cover startup, all four payload sizes, reopens and filesystem activity. They cannot allocate the small write difference to a case or phase, or establish a physical host write difference. [Owner phase timings and process counters](STREAMED_OWNER_COST.md#matched-one-pass-staging-results)

Run the synthetic parser and pairing tests on Linux.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --example large-trials
```
