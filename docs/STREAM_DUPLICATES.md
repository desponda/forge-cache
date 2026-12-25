# Standard-owner ByteStream duplicate cost

Compare prepared singleton admission at `ae33e4830687e2d1fa5d681048a0c9b0e24a9bd9`
with the ARM baseline at `1875e96`. Both use hardware SHA-256 where
available. The candidate moves one input hash per buffered upload out of
the writer lock. Every duplicate still reads and verifies its stored
payload. Expect possible changes in wall throughput and latency under
concurrency. Total owner CPU also includes RPC handling, decoding,
index work and stored-payload verification, so it cannot isolate lock
hold time.

## Repeat on Linux ARM64

Use clean checkouts with the same compiler, target and release settings.
Set `BASE` and `CANDIDATE` to those checkouts. Set `TOOLS` to the checkout
that contains this driver. The commands assume default target
directories. Build the same probe once and use it with both owners.

```sh
cargo test --locked --offline --manifest-path "$TOOLS/native/service/Cargo.toml" --example streamed-owner-cost
cargo build --locked --offline --release --manifest-path "$BASE/native/service/Cargo.toml" --bin forge-service
cargo build --locked --offline --release --manifest-path "$CANDIDATE/native/service/Cargo.toml" --bin forge-service
cargo build --locked --offline --release --manifest-path "$TOOLS/native/service/Cargo.toml" --example streamed-owner-cost

base=$BASE/native/service/target/release/forge-service
candidate=$CANDIDATE/native/service/target/release/forge-service
probe=$TOOLS/native/service/target/release/examples/streamed-owner-cost
sha256sum "$base" "$candidate" "$probe"
getconf CLK_TCK
```

Give `TMPDIR` a private directory on the intended test filesystem. Use
the same dedicated guest and filesystem for each cell, with no other
client or benchmark active. This command issues one fresh trial and
prints one JSON report only after all checks pass.

```sh
"$probe" duplicate "$base"      128 4 disjoint > base.json
"$probe" duplicate "$candidate" 128 4 disjoint > candidate.json
```

Repeat for all combinations of `4|128` KiB, `1|4` lanes and
`hot|disjoint`. Alternate which executable runs first within each paired
cell. Capture at least six pairs and keep every result and execution
failure. Pin identical guest CPU and memory allocations and preserve the
kernel, filesystem and executable hashes. Use a separate experiment for
peer traffic or cold media reads.

A hot cell repeats one digest across independent connections. A disjoint
cell cycles through 32 keys per lane with no cross-lane keys. Every
cell submits 4,096 valid duplicate writes with one outstanding request
per lane. The probe generates deterministic payloads and frame templates
before timing. It handles at most 16 MiB of seed payload, including the
four-lane 128 KiB disjoint case. Seeding, one warm-up upload per lane,
and a sequential hash of the committed segment all happen before
measurement, so disjoint access can still hit the OS page cache. A
multi-lane trial requires observed overlap at the client.

Each timed write must acknowledge the declared size. The probe fails
the cell on any other result. An untimed counterfeit duplicate must
return `InvalidArgument`. The probe kills and reaps the owner, explicitly
reopens the volume and verifies every seeded object's status, raw bytes
and digest. Segment length and digest must survive the duplicate load
and strict reopen.

## Compare receipts and counters

Check both commands exited successfully and that their executable hashes
match the build record. Compare the exact ordered key schedule inputs
and outcome ledger. For example, with jq available:

```sh
jq -eSc '{workload,checks}' base.json > base.contract.json
jq -eSc '{workload,checks}' candidate.json > candidate.contract.json
cmp base.contract.json candidate.contract.json
```

The time window excludes generation, seed, warmup, counterfeit, and
reopen checks. Wall time includes copying each frame template and handling
its response. Nearest-rank RPC times start after the template is copied
and include the acknowledgement check. Report paired calls/s using
`4096 * 1e9 / elapsed_ns`, p50/p95/p99 and measured peak client
concurrency. Convert user and system ticks with the guest's recorded
`CLK_TCK`, then normalize by 4,096 acknowledgements. Abort on procfs
access failure, a changed owner instance or a cumulative counter
regression.

`supplied_payload_bytes` excludes framing. `expected_resident_verification_bytes`
is a logical count derived from the duplicate contract, with one object's
length per successful request. The [store regression](../native/service/src/store/tests/repeated_items.rs)
independently checks the count of existing-object verification calls.
`rchar` includes all reads charged to the process, including metadata
and protocol activity. `read_bytes` and `write_bytes` are Linux process
I/O accounting. Page-cache hits and filesystem writeback can separate
these counters from file reads or device activity. None measures
physical media traffic or bytes hashed. This driver does not attribute
CPU to the writer lock, and no throughput improvement is assumed.

## Fresh 400 MiB upload companion

On Linux use the same release probe with a private `TMPDIR` on a dedicated
filesystem mounted on a whole block device. The probe creates an empty
standard owner with a 1 GiB logical limit and clears inherited owner
settings. Run one trial per command for each of 1, 4 and 8 lanes.

```sh
TMPDIR="$TRIAL_SCRATCH" "$probe" fresh "$candidate" 4 > fresh.json
```

The corpus is 3,200 ordered 131,072-byte objects. Preflight checks the
framed payloads and refuses any shared CDC chunk. Match
`workload.ordered_sha256` across lane counts and executable pairs.
Connections persist across 128-object windows. Each window prepares at
most 16 MiB of payload before its upload timer starts. The report keeps
setup, preparation, upload windows, the full upload phase, filesystem
drain and strict readback times separately. Each object has one planned
write and one receipt, including failures and objects never attempted
after the deadline.

The owner process counters span the upload phase, including preparation
gaps. The guest device counters span the baseline sample after the
initial filesystem sync through the post-upload filesystem sync.
That window includes writeback and flushes caused by the final sync.
The device counters use 512-byte accounting sectors and cover the
whole guest device. They may include other traffic on that device.
The probe samples before stopping the owner or starting readback.

After the sync, the probe kills and reaps the owner, strictly reopens
the same volume and checks every planned object byte-for-byte against
its generated payload and independently hashes the returned stream.
An upload error still fails the trial if later readback finds the
object. Keep the complete result and command exit status for each arm.

### Audit a fresh pair offline

Extract exactly one raw JSON receipt per arm. If the input is a serial
capture, confirm the launcher exit and framing before extracting. Set
the expected owner SHA-256 values from the build record and the kernel
release from the guest record. Pass receipt files of at most 512 KiB.

```sh
"$probe" audit-fresh base.json "$BASE_OWNER_SHA256" \
  candidate.json "$CANDIDATE_OWNER_SHA256" "$GUEST_KERNEL_RELEASE"
```

The audit matches the workload and corpus, checks every acknowledgement,
recomputes p50 and p99, and rederives the guest byte and flush counts from
the raw block snapshots. Keep both input receipts alongside the audit.
The receipt attests to post-upload filesystem sync followed by process
kill and strict reopen. An abrupt loss before sync or independent
process-lifecycle evidence requires a separate trial.
