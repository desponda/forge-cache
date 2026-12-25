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

Each input is limited to 256 KiB and each line to 16 KiB. The reader requires distinct service hashes, stable hashes within each arm and a matching case selection, architecture, kernel and filesystem type across the reports. Exact repeated reports are rejected. The seed, frame pattern, quotas, reopen mode and the four fixture digests are pinned to `streamed-owner-cost-v1`. The reader checks the phase order, logical bytes, range, timing and segment accounting. Only the unique write grows the segment. The duplicate and reopened replay each account for a full upload with zero growth. The range and strictly reopened full read must account for exactly the expected verified bytes. The driver emits the case row only after its actual acknowledgement, status, byte and strict-reopen checks finish. The offline reader cannot repeat those checks or establish the driver build, sample independence, device identity or matching cache state from the report alone.

## Read the evidence

- Each pair contains both raw case results and signed candidate-minus-baseline deltas for phase elapsed time and available process I/O fields. Positive elapsed deltas are slower. Unavailable counters remain `null` and zero remains zero. A signed I/O delta below the JSON signed 64-bit range is rendered as a decimal string. The tool emits no comparison for mismatched inputs and uses no ratios.
- `logical_bytes` is the payload the driver sent or verified. `rchar` and `wchar` count bytes through process I/O calls. The task's `read_bytes`, `write_bytes` and `cancelled_write_bytes` are separate process counters. Keep all three and do not subtract cancellations to infer net writes. The report cannot attribute `rchar` to scratch, payload or index files. Use per-file tracing or an instrumented byte-count fixture for that claim.
- The optional guest disk window uses one `FORGE_BLOCK_STAT_BEFORE=DEVICE` line before the workload header and one `FORGE_BLOCK_STAT_AFTER=DEVICE` line before the exit marker, after the final case. Each device name is followed by a space and the 17 counters from that dedicated device's Linux `/sys/class/block/DEVICE/stat`. Use the same device for both samples. The reader retains both rows and converts sector deltas to 512-byte units. The counters cover the whole guest device across the invocation, including starts and reopens. Report them separately from per-process and per-phase figures. They do not establish host device traffic or device amplification. Historical 17-number rows with no device label are retained as raw rows without conversion.

The reference four-case guest capture recorded 402,653,184 process `rchar` bytes and zero process `read_bytes` on both 128 MiB upload phases. The duplicate grew the segment by zero bytes, while process `write_bytes` still advanced by 134,217,728. That capture provides one service arm and unlabeled guest block rows. It cannot establish an implementation delta or how the process reads were distributed across files.

Run the synthetic parser and pairing tests on Linux.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --example large-trials
```
