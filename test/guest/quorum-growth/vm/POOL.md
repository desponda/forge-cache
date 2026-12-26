# Shared-listener pool during the ten-guest outage

This variant of the [combined outage drill](OUTAGE.md) uses the Linux
`quorum-pool` worker supervisor. It exercises six pinned owners and three
voters on their own guests and retained ext4 volumes. The control guest
uses two router workers on `127.0.0.1:19000`, with 32 MiB of CAS RAM per
worker and second-hit admission.

Build the service and probe for the architecture of the Linux guest.
Use the resulting binaries in both phases.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example quorum-growth-probe
sh test/guest/quorum-growth/test-outage-evidence.sh
```

1. Stage the fresh and reopen directories as in [OUTAGE.md](OUTAGE.md),
   using this revision's copies of all guest scripts. In each phase,
   create the empty, read-only `bin/pooled-mode` next to `bin/outage-mode`
   before launching. Leave `pending-order` and `traffic-plan` absent.
   Build and sign the checked-in launcher as in [OUTAGE.md](OUTAGE.md).
   The pooled marker selects the launcher mode. Use `./scale 3` in each
   phase and keep its stdout as `host.log`. The launcher records the
   boot identity and file identity of each attached disk before releasing
   the guests.
2. Run the fresh phase. Wait for all ten guests to report readiness
   before publishing `go`. Keep the standard owner and voter stop and
   rejoin confirmations. The fresh control guest runs
   `sh /host/growth.sh guest-pool-repair`. Require its normal combined
   outage receipts plus a successful `pool_respawn` JSON record before
   `CONTROL_COMPLETE`. The two concurrent outage lanes must both report
   port 19000. Keep the console and `/data/evidence` on failure.
3. After clean shutdown, boot the same ten disks in their original slots.
   The control guest's `reopen.sh` reuses the bootstrap and the committed
   topology, starts the same pool configuration, verifies all nine
   objects and actions through the stable endpoint, then verifies 27
   exact copies directly through the pinned owners. Require new boot
   identities, the original role disks, zero repair debt, identical
   committed CONFIG and the same successful shutdown as in the original
   outage drill.

The pool reports readiness only after both children start. While owner 6
and voter 3 are still down, the probe reads existing ID 255, signals one
original worker via a pidfd, waits for a different PID in that worker
slot, and reads ID 255 again via the original port. It checks the
supervisor and sibling process identities and the inherited socket at
both ends of the fault. The eight outage writes and six outstanding
repair rows are checked separately. After the owner returns, the drill
requires repair to zero with the third voter still down.

The two client lanes use separate channels on one endpoint. The listener
chooses which worker accepts each connection. The recorded reads bracket
replacement and allow a fresh channel after it. They provide no
measurement of RPC interruption or latency during the worker fault.

On Linux, pass the paired phase directories to the offline verifier.
It checks the host's ten ordered disk attachments,
twenty distinct boot identities, the live owner and voter witnesses,
the shared-endpoint receipts, and the six repair rows before and after
worker replacement. It also matches the catalog and active copies
across boots.

```sh
CARGO_BUILD_JOBS=1 cargo run --locked --offline \
  --manifest-path native/Cargo.toml --no-default-features --example quorum-guests -- pooled-outage "$ROOT"
```

## Observed paired run

Harness revision `53a78f50` passed both phases on one Apple Silicon
host with ten isolated Linux guests. The Linux service and probe were
the unchanged ARM64 musl development binaries built at `4a0d680e`.
The two earlier fresh attempts ended after the six-row debt audit.
The diagnostic attempt captured only one original worker-ready line
through the stderr pipe, and the probe refused to signal a worker.
Bounded regular-file capture let the probe verify both original workers
and the replacement in the next run.

The paired verifier matched all ten original files across twenty boot
identities and checked all four owner and voter outage witnesses. It
confirmed eight outage writes and their actions, unchanged debt of six
across replacement, and zero debt after owner rejoin while the third
voter was down. Reopen verified nine objects and actions on both client
channels and 27 direct copies. All guests exited cleanly and the six
bridge receipts reported zero drops. Re-running the verifier produced
the same report. This was a correctness run on one physical host.

## Sample continuity during worker loss

The earlier paired run bracketed replacement with exact reads. To test
an in-flight request, stage an additional empty regular file
`bin/continuity-mode` in both phases, alongside the two existing mode
markers. The launcher and disk handoff are the same. The boot script
selects `guest-pool-repair` when this marker is absent and
`guest-pool-continuity` for the fresh phase when it is present.

The continuity probe holds a verified 16 KiB HTTP/2 response prefix
on the worker selected for SIGKILL. It matches the established local
socket to that worker and withholds stream credit, so the original
response cannot complete before the kill. It then requires a transport
failure and performs one exact read from zero through a new connection
to the same endpoint. The survivor must complete that retry and accept
a duplicate CAS write to an already published object on the healthy
triple. The probe also verifies that object's bytes, write status and
action via a separate channel. Samples before and after the fault use
the same CAS replay. A failed write fails the drill and is never
replayed by the workload.

The probe checks the live child roster before and after the retry and
the concurrent write. Both must fit entirely between the old worker's
exit and the appearance of a replacement process. The three CAS
replays use ID 262, already included in the ordinary cold audit. The
legacy eight writes, six repair rows, and retained-volume checks still
run. This is a bounded sample of successful service through the
survivor and a measured interruption of one connection. It does not
estimate general availability or mutation latency.

Use the matching offline verifier command. Its `pool_continuity`
evidence ties the transport failure, retry and three write acknowledgments
to the original control boot and worker identities. All timestamps
are microseconds on the one probe clock.

```sh
CARGO_BUILD_JOBS=1 cargo run --locked --offline \
  --manifest-path native/Cargo.toml --no-default-features --example quorum-guests -- pooled-continuity "$ROOT"
```

### Observed continuity run

Run03 passed both phases on one Apple Silicon host at
`e952369fcbee4dbbc8489e1f62886a76494876f8`. The Linux guests used the
`aarch64-unknown-linux-musl` `guest-lab` binaries from that revision.
The run used Cargo's unoptimized development profile with debug
information and incremental compilation disabled, plus etcd 3.7.5.
Build the same guest targets from the repository root.

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 \
  CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld \
  CC_aarch64_unknown_linux_musl=clang AR_aarch64_unknown_linux_musl=ar \
  cargo build --locked --offline --target aarch64-unknown-linux-musl \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example quorum-growth-probe
```

| Staged Linux binary | SHA-256 |
| --- | --- |
| `forge-service` | `5bf2b2528ee23378af554ba7740d2fd59056ca2665b125ba396bc27e1eb3eaf0` |
| `quorum-growth-probe` | `70fa75fa3c2d51f00407e13eff505728c6d127e3e99cf26683e34d1ce9df1322` |

The host executed `quorum-guests pooled-continuity "$ROOT"` using the
same verifier source in a host-native development build. Re-running the
verifier on the retained phase directories produced a byte-identical
`forge-quorum-pool-continuity-guests-v1` report.

With owner 6 and voter 3 still down, the held read failed with a
transport I/O error after a verified 16,384-byte wire prefix, including
gRPC and protobuf framing. A new connection to port 19000 read all
131,072 expected payload bytes and reached stream completion. The
probe verified three duplicate CAS writes, one before the kill, one
during the single-worker sample and one after observing replacement
readiness. All three writes were accepted on their first attempt.

| Observation | Run03 | Definition |
| --- | ---: | --- |
| Signal return to observed read failure | 21,957 µs | `read_retry_us[0] - kill_us` |
| Observed read failure to verified whole read | 1,400 µs | `read_retry_us[2] - read_retry_us[0]` |
| Retry start to verified whole read | 1,400 µs | `read_retry_us[2] - read_retry_us[1]` |
| Signal return to verified whole read | 23,357 µs | `read_retry_us[2] - kill_us` |
| Single-worker sample | 10,010 µs | `gap_end_us - gap_start_us` |
| Retry and write sample overlap | 1,346 µs | `min(read_retry_us[2], writes_us[1][1]) - max(read_retry_us[1], writes_us[1][0])` |
| Signal return to observed replacement readiness | 362,792 µs | `replacement_ready_us - kill_us` |

Timestamps come from the probe's monotonic clock. `kill_us` is
recorded after the signal syscall returns. The first retry timestamp
marks when the client observes the failure after the first survivor
roster check. The retry interval starts before connecting and ends
after exact bytes and stream completion have been checked. The three `writes_us` tuples record each write
sample's start before connecting, acknowledgment, and completion of its
separate readback. Count the write only through acknowledgment. Both
intervals include connection setup. This measures overlapping client
operations and does not determine when the server handled each RPC.
Child roster checks bracket the
single-worker sample. The replacement timestamp marks observation of
the readiness receipt and includes polling delay.

The offline verifier checks the continuity counts, fixture digest and
timestamp ordering and binds the continuity row to the worker and boot
identities in the respawn receipt. Host slot and role receipts
independently bind both boots to the ordered disk attachments and live
outage witnesses. The verifier matched ten original disk files across twenty distinct boots and four
host-observed owner and voter transitions. Repair debt stayed at six
through worker replacement and reached zero after owner rejoin while
voter 3 remained down. Cold reopen verified nine objects and actions
over two client channels and 27 copies directly on the assigned
owners. All twenty guest exits were clean and the six bridge receipts
reported zero dropped frames.

These timings describe one intentionally interrupted connection and
one overlapping survivor sample. The write samples replay an existing
object on the healthy triple. The after-replacement sample uses the
shared endpoint, where either worker can accept the connection. The
run measures neither sustained availability nor behavior after
losing a physical host.

For a separate router guest failure while the surviving pool has one
worker and placement is pending, use the [dual-router rehearsal](dual/README.md).
