# Paired live-growth receipts

`growth-trials` compares six existing [persistent guest expansion](GUEST_EXPANSION.md)
captures offline. It reads one capture directory for each unpaced and
paced run in three adjacent matched pairs. Keep the capture tree read-only.

```sh
CARGO_BUILD_JOBS=1 cargo run --offline --locked --release \
  --manifest-path native/service/Cargo.toml --example growth-trials -- "$CAPTURE_ROOT"
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --example growth-trials
```

The root contains `trials.log` and `{u1,p1,u2,p2,u3,p3}{exp,re,au}/`.
Each phase directory contains `host.log` and exactly the seven node logs
`node1.log` through `node7.log`. The schedule records a service binary
fingerprint and all three phase completions for each trial. The reader
checks that the two variants have distinct fingerprints, each variant
keeps one fingerprint, and the two sides of each pair ran consecutively.
Full measurements come from the node logs. The runner's truncated JSON
console progress is ignored.

Each guest must report its expected node slot, phase listener and clean
exit. Boot IDs must differ across all guests, phases and trials, and each
process delta must match its guest boot. The reader checks the initial
and committed owner roster, the ordered growth marks, acknowledged
foreground volumes, routed verification before and after restart, and
both direct-audit ranges on all six owners. It independently hashes the
guest corpus and applies the reference weighted placement to recompute
exact hit and miss counts. Every pair must have the same corpus and
foreground volumes. Supported seed and foreground-write object counts are
512 and 64, or 2,048 and 512, with 128 KiB objects in both cases.

Only expansion node 7 can report `FIRST_DESTINATION_BYTES`. It must
report it exactly once after `OWNER_READY`. The guest checks that its
destination segment holds bytes. The adapter then releases the router's
`copying` wait, and the router records `observed-target-bytes` before
starting the foreground reader and writer. Readback starts after both
commands finish. The slower of the two reported foreground durations
plus the readback duration must fit between `observed-target-bytes` and
`foreground-complete`, with 10 ms allowed for the resolution of the
router's uptime marks.

The inventory walk visits every seeded object, plus any foreground
insertions that it encounters ahead of its cursor. For each placement
class, moving and stationary, the scan must include all seeds in that
class and at most its independently placed foreground writes. The
incoming owners start on fresh volumes. Each moving foreground key is
written to all three incoming owners before appearing on the source.
The walk therefore reports exactly three destination writes per moving
seed, even when it scans moving foreground keys. Reported logical
bytes count all scanned moving objects at 128 KiB each.

The JSON report gives each run in capture order, paced-minus-unpaced
timing changes, foreground and reopen p99 maxima, and guest block and
process writes by phase and role. Slower or more expensive complete runs
remain in the comparison. A failed or incomplete capture exits with a
diagnostic and emits no comparative ratios. The reader preserves supplied
bridge drop and retry counters. Unknown flush data remains unknown.

## Capture a new comparison

Use the [host runner](../test/guest/growth-trials/run-pairs.sh) with an
existing disposable guest launcher that implements the adapter contract
below. Build matching Linux ARM64 binaries with the offline command in
[the guest expansion guide](GUEST_EXPANSION.md#prepare-the-isolated-lab).
Supply two executable `forge-service` builds with `guest-lab` enabled,
one from the unpaced revision and one from the paced revision. Both need
the guest owner, router, health and live growth commands. Record the
source revisions, build options, Rust toolchain, launcher version, guest
kernel and volume configuration alongside the capture. Keep all inputs
and launcher assets fixed across the three pairs. Use one build of
`guest-load`, `guest-usage` and `disk-deltas` for both variants.

```sh
runner=test/guest/growth-trials/run-pairs.sh
"$runner" --check small "$CAPTURE_ROOT" "$LAUNCHER" "$GUEST_TOOLS" "$UNPACED" "$PACED"
"$runner" small "$CAPTURE_ROOT" "$LAUNCHER" "$GUEST_TOOLS" "$UNPACED" "$PACED"
```

Pass absolute paths. Use a new capture root under an existing writable
parent. The host needs a POSIX shell, `timeout` or `gtimeout` with
`-k` support, and `sha256sum` or `shasum`. Preflight checks the input
paths and distinct service hashes without running the launcher or creating
the capture. The runner stages inputs under the new root, rotates the
trials in order `u1 p1 p2 u2 u3 p3`, and stops at the first failed phase.
It retains the partial capture and launcher diagnostics. Run the offline
reader above to validate the phase contents and produce the comparison.
Run `sh test/guest/growth-trials/test-run-pairs.sh` for offline launcher
contract and malformed transcript checks.

| Profile | Initial seed | Foreground reads | Foreground writes | Post-publication writes | Total verified |
| --- | ---: | ---: | ---: | ---: | ---: |
| `small` | 512 | 128 | 64 | 64 | 640 |
| `wide` | 2,048 | 1,024 | 512 | 64 | 2,624 |

Both profiles use two reader lanes, one writer lane, and a weight-1
append to a weight-1 group. The router uses three acknowledgements and
`FORGE_CLUSTER_PARALLEL=1` for both variants. The builds select the
growth implementation. Run each profile under its own new capture root.

### Launcher adapter contract

The host calls `LAUNCHER PHASE_DIR PREVIOUS_PHASE_DIR` with a 600-second
timeout and a 10-second kill grace. Phase paths are absolute and the
working directory is `PHASE_DIR`. The launcher must supervise and reap
all its guests on completion, signal or failure. Use a disposable
seven-guest Linux ARM64 lab, three vCPUs and 1.5 GiB RAM for the
router, and one vCPU and at least 640 MiB RAM for each owner. Keep CPU,
memory and disk settings fixed across all boots. The initrd needs procfs,
sysfs, virtio block and network drivers, ext4, standard shell utilities
including BusyBox `ip` and `timeout -k`, and a writable temporary directory.
The adapter may impose a shorter phase deadline and must terminate and
reap the lab on timeout.

- **Volumes and boots.** For the expansion phase (`exp`), the previous
  path is `-`. Start all seven guests with fresh disposable volumes.
  For `re` (cold reopen) and `au` (direct audit), boot all seven again
  using the preceding phase's cleanly stopped volume set in slot order.
  Place any new images, clones and artifacts under the new capture root.
  Attach a private 768 MiB, ext4-formatted virtio block volume as
  `/dev/vda` for each guest, with uncached I/O and full synchronization.
  The guest script mounts it at `/data` with `rw,noatime`, writes or
  checks a capture, trial and slot marker before opening a store, and
  unmounts the volume before a successful exit. Use fresh boot IDs for
  every phase and trial.
- **Network.** Put `forgeid=1` through `forgeid=7` and
  `forgegroups=2` on the respective guest kernel command lines. Keep
  the guests off external networks. Arrange six isolated IPv4 paths on
  two private bridges, one bridge for each group of three. Use virtio
  NIC MACs `02:46:43:00:ID:INDEX` where both suffix bytes are hexadecimal.
  The router has NIC indices 0 and 1. Guest `n+2` has one NIC with index
  `n = 0..5`. The guest script configures `192.0.2.(1+4n)/30` on the
  router and `192.0.2.(2+4n)/30` on the owner for that path.
  The serving router listens on `127.0.0.1:19000`, the original owners
  use ports 19101–19103 and the incoming owners use 19104–19106. The
  audit binds each owner's `127.0.0.1:19090` and leaves the router idle.
- **Signals.** Expose `PHASE_DIR/bin` read-only to each guest as `/host` and
  run `/bin/sh /host/run.sh` in the initrd. The adapter writes flags on
  the host side of the share. For `exp` and
  `re`, atomically create `bin/go` after all six owners emit
  `OWNER_READY`. During `exp` only, create `bin/copying` after node 7
  emits `FIRST_DESTINATION_BYTES`. After the router emits
  `ROUTER_COMPLETE`, create `bin/finish` so the serving owners take
  their final snapshots and stop. The audit phase needs no signals.
  Consume live output so forwarding delays do not change the measured
  overlap window.
- **Receipts.** Save complete stdout and stderr from each guest workload
  in `node1.log` through `node7.log` under the phase directory. Capture
  the single terminal `FORGE_VM_EXIT` emitted by the initrd supervisor
  after the guest script returns. Require successful VM shutdown as
  well. Keep each transcript within 64 KiB and fail if the limit is
  exceeded. The host strips one terminal carriage return per serial
  line and rejects duplicate, missing or nonzero exit records. Failed
  guest commands print bounded stdout and stderr tails before deleting
  scratch files. The host retains available logs on adapter failure. Emit exactly two
  `LAN sent=N dropped=N retries=N` records on adapter stdout, one per
  bridge, with actual unsigned decimal counters. Send launcher
  diagnostics to stderr. Finish the adapter successfully only once the
  logs and volume set are ready for the next phase.

The overlap gate uses destination file growth, unchanged membership at
the foreground checkpoint and an active grow command. It gives no
per-RPC copy overlap timestamps. A failed phase can leave a partial
capture and staged volumes. Start any repeat in a new directory with a
fresh volume set.

## Wide three-pair replay

Use the commands above with `wide`. This Linux ARM64 guest run used
Rust 1.101.0, locked release builds with `guest-lab`, kernel
`7.3.9-0-virt`, one router and six owners. Each guest had its own
768 MiB ext4 volume backed by a disposable APFS clone. All seven ran on
one physical machine. There were 126 distinct guest boots.

The serial control `60e9799` and candidate `1c35ada` share the bounded
inventory retry. The candidate changes writer pacing, transfer admission
and copy concurrency together. Its timing predates the detached-channel
watchdog fix. The service SHA-256 values recorded by the runner were
`5625e5646f4f93cc7b1106a8453a62c849f171582f466e303835401863a7c408`
and `fbd22f4179659c4b5f137b4c16b6ef800ddd35ef5c8949cb840baa1618ad01a8`
respectively.

| Run | Append to publication (s) | Read p99 (ms) | Write p99 (ms) | 512 writes (ms) | Cold verify (ms) | Owner block bytes written | Owner process bytes written |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| u1 | 63.82 | 50.77 | 222.21 | 6105 | 2917 | 1,857,298,432 | 1,768,366,080 |
| p1 | 55.11 | 41.04 | 223.04 | 6340 | 2911 | 1,857,765,376 | 1,768,534,016 |
| p2 | 54.10 | 40.14 | 253.67 | 6357 | 2917 | 1,857,769,472 | 1,768,521,728 |
| u2 | 63.72 | 46.67 | 234.45 | 6150 | 2946 | 1,857,650,688 | 1,768,464,384 |
| u3 | 65.09 | 52.62 | 243.95 | 6122 | 2916 | 1,857,257,472 | 1,768,464,384 |
| p3 | 55.08 | 38.90 | 239.55 | 6346 | 2871 | 1,857,359,872 | 1,768,378,368 |

Take the median of the three ratios within matched pairs. Publication
time fell 15.1% with a reduction of 8.71 to 10.01 seconds in each pair.
All three read p99 values improved. Foreground uploads took 3.7% longer
at the paired median. Write p99 rose by 0.83 and 19.22 ms in pairs 1
and 2, then fell by 4.40 ms in pair 3. Each run included 64 foreground
read RPCs and 32 write RPCs. The small samples limit tail estimates.
The background schedule can make writes slower even while capacity comes
online sooner. The block counter rose by 100 to 456 KiB per pair. It
includes foreground traffic and filesystem work on all six owners.

All 512 foreground writes succeeded and read back in each run. After
64 later writes, 2,624 objects passed routed verification both before and
after reboot. Direct checks per run found 2,597 hits on each original
owner and 1,349 on each new owner. The remaining 27 and 1,275 lookups
per owner respectively missed as expected. The inventory encountered
2,514–2,518 objects, of which 1,302–1,303 moved. Each run wrote exactly
3,153 destination copies. There were three bridge retries during `p1`
expansion and zero bridge drops across all phases.

### Earlier controls and failure recovery

Two earlier wide runs stopped during expansion of the second serial
trial. The instrumented repeat recorded `UNAVAILABLE` with `store busy`
on the source inventory. The first lacked this diagnostic. Neither run
contributes a timing ratio. Each retained all 2,560 acknowledged objects
through cold reopen of generation 1 and direct verification on every
source owner. Retrying with `46606c7` on the partially populated volumes
published generation 2. Of 3,966 required destination copies, one run
reused 807 and wrote 3,159, the other reused 852 and wrote 3,114. Cold
audits verified the original copies, 1,322 hits per new owner and the
remaining 1,238 misses per new owner.

An intermediate wide comparison of `e16939b` with `5b13d80` completed
three pairs. Serial publication took 65.42, 62.31 and 62.01 seconds.
Overlapped publication took 55.24, 54.66 and 53.77 seconds, down 13.3%
at the paired median. That policy delayed each moving key while writers
were active and shared outbound slots with foreground requests. It was
superseded after tests showed the risk to foreground admission and
to the running time of large inventories. The later results above keep
the write slowdown visible.

## Saved three-pair replay

Each measured run seeded 512 objects, verified 128 foreground objects,
acknowledged and read back 64 foreground writes, then added 64 objects
after cutover. Routed verify and reopen each checked all 640 objects.
Direct owner audits reported 2,832 verified copies and 1,008 expected
absences per trial. All guests exited cleanly. All 18 phase logs recorded
zero host bridge drops and retries.

| Pair | Unpaced publication | Paced publication | Change | Foreground read p99 change | Foreground write p99 change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 14.89 s | 13.02 s | −1.87 s | −0.23 ms | +38.86 ms |
| 2 | 15.77 s | 13.32 s | −2.45 s | +10.57 ms | −0.45 ms |
| 3 | 15.96 s | 13.83 s | −2.13 s | +5.76 ms | +18.70 ms |

The median paired publication time ratio was 0.867. The largest observed
foreground read p99 was 29.53 ms unpaced and 40.10 ms paced. The largest
write p99 was 229.64 ms unpaced and 236.27 ms paced. Those write tails are
the highest observed samples from four RPCs per run. Expansion owner
block writes ranged from 437,501,952 to 437,686,272 bytes unpaced, and
437,592,064 to 437,760,000 bytes paced. Process writes ranged from
413,945,856 to 414,056,448 bytes unpaced, and 414,027,776 to
414,044,160 bytes paced.

The marks bracket the runner's copy witness and foreground checkpoint.
They cannot identify which individual writes overlapped a copy RPC. The
capture runner supplies trial order, build provenance and interval
boundaries. The verifier checks their internal consistency. It does not
authenticate logs or recover the returned payload bytes from them.
Guest block and process counters have distinct scopes and do not measure
physical media writes. The run shared a single physical host and leaves
the [production gates](PRODUCTION.md#evidence-required-before-release) open.
