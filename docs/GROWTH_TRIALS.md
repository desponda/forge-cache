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
seven-guest Linux ARM64 lab with two vCPUs per guest, procfs and sysfs,
a loopback interface, standard shell utilities including `ip -4 -o` and
`timeout -k`, and a writable temporary directory. Use fixed CPU,
memory and disk settings throughout. A starting configuration is 1.5 GiB
RAM for the router, 640 MiB per owner and a separate 2 GiB virtual volume
per guest. These resource settings specify this fixture and are not
verified settings for the saved captures.

- **Volumes and boots.** For the expansion phase (`exp`), the previous
  path is `-`. Start all seven guests with fresh disposable volumes.
  For `re` (cold reopen) and `au` (direct audit), boot all seven again
  using the preceding phase's cleanly stopped volume set in slot order.
  Place any new images, clones and artifacts under the new capture root.
  Mount each guest's private `/dev/vda` ext4 volume at `/data` with
  `rw,noatime` and retain sync semantics. The guest script writes and
  checks a capture, trial and slot marker on that volume before opening
  any Forge store. The launcher owns mounting, clean unmount and VM
  shutdown. Use fresh boot IDs for every phase and trial.
- **Network.** Put `forgeid=1` through `forgeid=7` and
  `forgegroups=2` on the respective guest kernel command lines. Keep
  the guests off external networks. Arrange six isolated IPv4 paths on
  two private bridges, one bridge for each group of three. For path
  index `n = 0..5`, configure the router with
  `192.0.2.(1+4n)/30` and guest `n+2` with `192.0.2.(2+4n)/30`.
  The serving router listens on `127.0.0.1:19000`, the original owners
  use ports 19101–19103 and the incoming owners use 19104–19106. The
  audit binds each owner's `127.0.0.1:19090` and leaves the router idle.
- **Signals.** Share `PHASE_DIR/bin` read-write as `/host` and run
  `/bin/sh /host/run.sh` in each configured guest. For `exp` and
  `re`, atomically create `bin/go` after all six owners emit
  `OWNER_READY`. During `exp` only, create `bin/copying` after node 7
  emits `FIRST_DESTINATION_BYTES`. After the router emits
  `ROUTER_COMPLETE`, create `bin/finish` so the serving owners take
  their final snapshots and stop. The audit phase needs no signals.
  Consume live output so forwarding delays do not change the measured
  overlap window.
- **Receipts.** Save complete stdout and stderr from each guest workload
  in `node1.log` through `node7.log` under the phase directory. Append
  one final `FORGE_VM_EXIT=0` per guest only after the workload, unmount
  and shutdown have all succeeded. Keep each transcript within 64 KiB
  and fail if the limit is exceeded. Emit exactly two
  `LAN sent=N dropped=N retries=N` records on adapter stdout, one per
  bridge, with actual unsigned decimal counters. Send launcher
  diagnostics to stderr. Finish the adapter successfully only once the
  logs and volume set are ready for the next phase.

The overlap gate uses destination file growth, unchanged membership at
the foreground checkpoint and an active grow command. It gives no
per-RPC copy overlap timestamps. A failed phase can leave a partial
capture and staged volumes. Start any repeat in a new directory with a
fresh volume set.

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
