# Grow a shared large-file cache across twelve guests

Use this opt-in lab on a single Mac to check live placement changes and
strict cold reopen across independent Linux kernels. The guests share the
host, its storage and its power supply. For the standard profile and
prerequisites, see the [dual-router lab](../README.md).

From the root of a clean checkout containing both the service and this
harness, set `SCRATCH`, `BOOT`, `ETCD`, `TEMPLATES` and `LOCK` as in the
parent guide. Build both stock executables with `guest-lab` so the service
recognizes the explicit large guest commands. The router guests still
run the stock loopback `quorum-pool` behind the lab's private TCP relays.

```sh
(
  set -eu
  dual=test/guest/quorum-growth/vm/dual
  stock="$SCRATCH/stock"
  mkdir "$stock"
  CC_aarch64_unknown_linux_musl=clang AR_aarch64_unknown_linux_musl=ar \
    CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 \
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld \
    cargo build --locked --offline --release --target aarch64-unknown-linux-musl \
    --manifest-path native/service/Cargo.toml --features guest-lab \
    --target-dir "$SCRATCH/service-target" --bin forge-service --example quorum-growth-probe
  bin="$SCRATCH/service-target/aarch64-unknown-linux-musl/release"
  install -m 0555 "$bin/forge-service" "$bin/examples/quorum-growth-probe" "$stock/"
  git rev-parse HEAD >"$stock/source-commit"
  (cd "$stock" && shasum -a 256 forge-service quorum-growth-probe >SHA256SUMS)

  "$dual/build.sh" "$SCRATCH/dual-tools"
  "$dual/stage.sh" --large "$SCRATCH/trial" "$stock" "$BOOT" "$ETCD" "$TEMPLATES" "$SCRATCH/dual-tools"
  "$dual/run.sh" "$SCRATCH/trial" "$LOCK"
)
```

The run holds the shared lock across both boots and checks the staged
hashes, including the `shared-large-append-v1` marker, before each boot.
Reserve 3.5 GiB of free host space under the lock before starting and
1 GiB before each boot, separate from build artifacts. The host launcher
enforces in-phase disk and VM limits.

Do not edit or reuse a failed staged tree; retain it and create a new stage for
the next attempt.

`dual-host launch-large ROOT fresh|reopen` uses the same twelve ext4 images and
network as the existing command. Slots 1, 2–7, 8–10 and 11–12 remain controller,
owners, voters and router pools respectively. Keep the original
`peers-ready → bootstrap-ready → go` sequencing and distribute the exact
205-byte controller bootstrap, with `forge-catalog-config-2L\0` magic, to both
routers. Issue the normal `stop` markers after `DUAL_CONTROL_COMPLETE`.
This profile has no legacy arming or outage steps. Each role emits
`DUAL_LARGE_PROFILE` with slot, phase, boot and profile. The controller and both
routers emit `DUAL_LARGE_SPOOL` after validating empty scratch. Their scratch
paths on their respective ext4 images are `/data/copy-spool` and
`/data/router-spool/worker-{0,1}`. Owner limits are 160 MiB, 1,024 objects and
8,192 parts per owner. The shell requires original large index and segment
files on cold owner reopen.

Run `sh ../tests/pool-capture.sh` to check that disk-backed pools use the
bounded log pipes. A regular log limit would also cap worker scratch files.
Run `bash ../tests/large-transcripts.sh` on the host to exercise cross-boot
checks offline. They reject a changed manifest even if every cold execution
row matches the substituted binaries.

The verified client is called as `client VERB BOOTSTRAP ROUTE` on the controller.
Both paths are local files. For `large-seed`, ROUTE equals BOOTSTRAP. Subsequent
verbs receive the independent linearizable CONFIG value captured for their
phase. The client uses explicit router addresses
`203.0.113.11:19000` and `203.0.113.12:19000`, and verifies direct owners at
`192.0.2.(2+4*(slot-1)):19100+slot` against exact typed pins. Phase verbs have
32-second deadlines and must emit at most 16 KiB of newline-terminated JSONL
without payloads. Use the four-blob corpus from
`native/service/tests/quorum_large_growth/evidence.rs`.

| Verb | Required client evidence |
| --- | --- |
| `large-seed` | Publish the file and sidecar, publish the dependent action, and verify it through the opposite router. |
| `large-pending` | Verify the original action and file, prove the original moving file is absent on the target, write the moving late blob and stationary control concurrently through separate routers, and verify all six exact late copies. |
| `large-active` | Verify the action and exact bytes through both routers and all assigned owner pins. |
| `large-cold` | Repeat the active checks after a clean cold boot with no new writes. |

The run ends by invoking the same read-only verifier used for a retained
trial. From the repo root, replay verification without booting any guests:

```sh
test/guest/quorum-growth/vm/dual/verify.sh "$SCRATCH/trial"
```

It checks both staged hash manifests before calling the staged
`dual-host verify-large`. Require exit zero and `DUAL_LARGE_VERIFIED`,
which reports both phase durations, the committed revision and the
receipt and direct-copy counts. It consumes boot, exit, listener,
profile and scratch rows plus named `DUAL_REPORT` blocks. Validate exact probe
digests, sizes, routes, pin identities, completed RPCs and phase expectations
independently. Require the same committed CONFIG bytes and revision on cold
boot, generation 2 with zero repair debt, and exact copy coverage of four
receipts with three moving and 33,554,625 logical bytes. The drill checks
object counts and retrieved contents. It does not compare the individual
receipt revisions in etcd. The controller reports
prepared, committed and cold CONFIG revisions and hashes, plus the validated
status and growth outputs. `DUAL_LARGE_CONFIG phase=prepared|committed|cold`
carries the same revision and exact base64 CONFIG value for independent pin
and map validation. A prepared-phase report demonstrates traffic before
the copy worker starts. This slice requires no old-triple outage after cutover.

The controller retains its bootstrap in `/data/catalog.conf` and its
fresh CONFIG receipt in `/data/dual-large-fresh`. Preserve both through
the cold phase.

On failure, keep the staged trial. Inspect `host.err` and any `host.running`
in the failed phase directory first. `host.running` is the partial host
transcript. A successful phase renames it to `host.log`. Then
inspect the phase's `node1.log` through `node12.log` for guest failures.
Use the files under `fresh/` or `reopen/` to diagnose a failed child. A
missing receipt invalidates the phase. Correct the cause and stage a new trial.

## Observed result

An ARM64 trial at `ff01edc1` took 28.115 seconds for the fresh phase and
16.152 seconds for strict reopen, including boot and shutdown. An earlier
trial took 21.697 and 15.488 seconds respectively. These are whole lab
durations on a shared host. They cannot establish a storage latency target.
The two router pools each retained both workers and the same listener until
the stop check. The four receipts included three moving objects. Direct reads
verified all 12 assigned copies (100,664,178 bytes) after cutover and again
after restart. All six storage processes reopened the original files on the
same disks. The final catalog reported generation 2 and zero repair tickets.

The initial attempt closed the first upload when the pool inherited the
log file size limit. Switching to bounded pipe capture exposed a second
problem. A worker diagnostic could be missing while the process was
already listening. The lab now checks the actual child roster, process
start times and inherited listener before and after serving. This trial
covers prepared-state writes and clean cold restart. It does not measure
continuous traffic throughout migration or independent host loss.

## Replace a missing disk after cold restart

This optional third boot tests a failed volume after the expansion and
clean restart above. It leaves owner 4's original image detached. Both
router guests start without that port. The lab starts the replacement
only after the client has verified the surviving copies.

Supply one additional **empty** image as `$TEMPLATES/node13/disk.img`.
It must have its own filesystem UUID and must never have been mounted.
Do not copy an enrolled owner's image. On the Linux preparation machine,
run this in a new directory alongside the other twelve templates. The
`mkdir` must succeed. Use a new regular file and preserve sparseness
when transferring all thirteen images to the APFS scratch volume.

```sh
(
  set -eu
  umask 077
  mkdir "$TEMPLATES/node13"
  cd "$TEMPLATES/node13"
  set -C
  : >disk.img
  truncate -s 768M disk.img
  mke2fs -t ext4 -b 4096 -m 0 -L forge-data \
    -E nodiscard,lazy_itable_init=0,lazy_journal_init=0 -F disk.img
)
```

Use the same clean checkout, binaries and environment as for the
two-boot run. Stage a new trial. This command runs all three boots.
The last command checks the saved evidence without launching guests.

```sh
(
  set -eu
  dual=test/guest/quorum-growth/vm/dual
  trial="$SCRATCH/replacement"
  "$dual/stage.sh" --large-disk-loss "$trial" "$SCRATCH/stock" \
    "$BOOT" "$ETCD" "$TEMPLATES" "$SCRATCH/dual-tools"
  "$dual/run.sh" --disk-loss "$trial" "$LOCK"
  "$dual/verify.sh" --disk-loss "$trial"
)
```

Require `DUAL_DISK_LOSS_VERIFIED` and retain the whole trial directory.
A successful trial proves the following sequence.

1. The original eleven guests reopen. Both routers confirm that the
   lost endpoint refuses a new local connection. Each router returns
   the expected action and four blobs. Nine direct reads verify every
   surviving assigned copy. CONFIG remains unchanged.
2. Guest 5 boots on the thirteenth image. The new owner presents a
   different identity. Both relays reopen their routes. The client
   confirms the candidate is missing the assigned blobs and cannot
   serve under the retired identity. Only then may router A run
   `quorum-replace`.
3. Both routers return the same ten results and all twelve direct
   reads match. The verifier checks the changed placement, original
   surviving identities, new generation, catalog counts and empty
   repair queue. A repeat of the old boot cannot supply these receipts.

At `a4a77153` the three phases took 21.693, 15.709 and 23.679 seconds,
including startup and shutdown. The catalog advanced from revision
10 to 13 and generation 2 to 3. The replacement verified three objects
totaling 33,554,625 logical bytes. These are wall times on one physical
host. The trial exercises cold loss, reads and replacement. It does
not cover a live unplug, a client retry during transfer, sustained
degraded writes or an independent host outage.

An earlier attempt kept a loopback relay listening over the absent
backend. The worker observed a broken pipe and refused startup. The
lab now omits that listener until the candidate is ready. An endpoint
that accepts and then closes remains a distinct, ambiguous failure.
