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

## Rejoin the original owner during live repair

To require an actual Bazel cache hit while the owner is offline, use
[the extended recovery test](BAZEL_RECOVERY.md). Choose the variant
before staging. The procedure below checks the storage protocol directly.

This opt-in third boot follows the normal large `fresh` and `reopen`
phases. It stops owner 4 (guest slot 5, port 19104) while a client is
reading through both routers, writes one large object with the two
remaining acknowledgements, and requires the resulting repair ticket.
The launcher then reboots owner 4 on its original disk, checks that the
strictly reopened owner has the original pin, restores the routes, and
waits for the repair ticket to drain. It is a same-host lab scenario; it
does not establish recovery from a separate host, power, or storage
failure.

This is a separate scenario from the disk-loss and live-loss runs above;
use a fresh stage directory and the original twelve templates.

Use the same macOS host, tools, inputs, environment, and shared lock
described above. Start with the twelve original sparse ext4 templates;
this phase does not use `node13` or replace the volume. Use a new stage
directory for the attempt. Staging and verification are offline; only
`run.sh` launches guests. The runner holds `LOCK` for all three phases.

```sh
(
  set -eu
  dual=test/guest/quorum-growth/vm/dual
  trial="$SCRATCH/live-repair"
  "$dual/stage.sh" --large-live-repair "$trial" "$SCRATCH/stock" \
    "$BOOT" "$ETCD" "$TEMPLATES" "$SCRATCH/dual-tools"
  "$dual/run.sh" --live-repair "$trial" "$LOCK"
  "$dual/verify.sh" --live-repair "$trial"
)
```

The stage records the fixed `shared-large-live-repair-v1 owner=4`
selector, transformed owner script, helper scripts, phase settings, and
separate hashes. It refuses an existing trial, requires the same
ARM64 `guest-lab` tools as the earlier large run, and checks 3.5 GiB of
free physical scratch. The runner rechecks staged files and requires
1 GiB free before each boot; the live-repair phase has a 240-second
external deadline. Keep the stage and logs if any phase fails. Do not
reuse or edit a failed stage.

During the third phase, the client checks the exact action result on
each of two retained router sessions before the held reads, after those
reads finish with the owner down and after direct checks of the repaired
owner. Each lookup gets one attempt. Both routers must report the
expected route closure. After the degraded upload the catalog must
show one repair ticket and the same CONFIG cut. The
host writes the prior owner boot ID to the restart marker only after the
old guest and disk attachment are released and its console is drained.
The guest accepts that marker only for owner 4 in this phase, with its
prior `running` receipt and existing empty guard. It does not format the
disk or bypass strict reopen. After readiness, the service reports the
member ID loaded from that disk; the verifier matches it against the
recorded pin before restoring the relay. The client and catalog checks
then require the original data and route to work and repair debt to be
zero.

For a retained stage, repeat the evidence check without booting guests:

```sh
test/guest/quorum-growth/vm/dual/verify.sh --live-repair "$SCRATCH/live-repair"
```

Require `DUAL_LIVE_REPAIR_VERIFIED`. It reports the phase duration,
CONFIG revision and generation, two surviving copies and one
repair ticket before rejoin, then three copies and zero tickets. A successful run verifies
the scripted client reads and writes, the restart witness and pin,
unchanged CONFIG, and matching staged transcripts. It does not measure
production recovery time, test arbitrary process or disk failures, or
show that writes can continue when fewer than two owners acknowledge.
On failure, inspect `live-repair/host.err`, `host.running` if present,
then `live-repair/node1.log` through `node12.log` and `node5-rejoin.log`.
Keep those logs with the unchanged stage for diagnosis.

## Hold a router connection across live owner loss

Use this separate third boot to test a read-only cache hit across the
forced stop of owner 4 (guest slot 5, port 19104). Start with the twelve
original image templates, `node1/disk.img` through `node12/disk.img`.
Build the stock service, probe and dual tools from the same clean checkout
using the first command block through `"$dual/build.sh"`. Then, from the
repository root with the same environment and shared lock, stage a new trial.

```bash
(
  set -eu
  dual=test/guest/quorum-growth/vm/dual
  trial="$SCRATCH/held-hit"
  "$dual/stage.sh" --large-live-loss "$trial" "$SCRATCH/stock" \
    "$BOOT" "$ETCD" "$TEMPLATES" "$SCRATCH/dual-tools"
  "$dual/run.sh" --live-loss "$trial" "$LOCK"
  "$dual/verify.sh" --live-loss "$trial"
)
```

The run performs fresh expansion and strict reopen before starting
`live-loss` under the same lock. The final command rechecks the hashes and
transcripts without booting guests. Staging records the exact
`shared-large-live-loss-v1 owner=4` selector in `inputs/live-loss-plan`
and `live-loss/bin/live-loss-plan`. The third share has its own
`live-loss-inputs.sha256` manifest. The third boot reuses all twelve trial
images. The host requires at least 16 GiB RAM, 3.5 GiB free physical scratch
at the start and 1 GiB before each boot. Each host phase has a 310-second
deadline. Allow separate space for offline build artifacts.

Require exit zero and `DUAL_LIVE_LOSS_VERIFIED`. A completed trial includes
all of the following evidence in order:

1. **Before the stop.** The controller in guest 1 validates generation 2
   and runs `large-cold`. Its 22 rows cover both routers and all 12 direct
   assigned copies. The controller then opens one HTTP/2 connection to
   router A in guest 11. On that connection, three exact file reads and
   the dependent action hit produce `large-live-warm`. The host requires
   that report and at least 1 MiB returned through A's owner-4 relay.
   The counter covers all of A's routed traffic since this boot,
   including the earlier cold probe. Direct owner reads bypass the
   router relay. This establishes activity on that route. It cannot
   identify which replica served a particular client request.
2. **The cut.** The host fences guest 5 on the private LAN and confirms
   its forced stop before publishing `owner4-cut`. The two router relays
   close their owner-4 listeners and drain their pumps. The host
   publishes `owner4-routes-closed` only after both closure receipts.
3. **After the cut.** The original HTTP/2 connection returns the exact
   file and sidecar and the client exits successfully. The controller
   confirms the four warm rows are byte-identical and publishes only
   the two new rows as `large-live-held`. The separate
   `large-disk-loss` probe returns ten routed results through both
   routers and nine direct surviving copies, for 19 rows. CONFIG bytes
   and revision stay unchanged, with four CAS receipts, one action, zero
   repairs and a cleared worker. The final verifier checks that both
   original router pools kept their parent, worker and listener
   identities and that the surviving guests shut down normally.

The held client has 20 seconds to produce the warm prefix and a
54-second total deadline. Each separate cold or degraded probe has
32 seconds. Each capture is bounded to 16 KiB of newline-terminated
JSONL without object payloads.

If the trial stalls before the cut, compare `live-loss/node1.log` with
`live-loss/node11.log` and the phase's `host.err` and `host.running`.
Look for a complete `large-live-warm` block and
`DUAL_OWNER4_RELAY slot=11 … state=warm bytes=…`. A complete warm
client report alone cannot release the cut. A relay witness from router B
also cannot satisfy the A-side gate. Keep the failed trial and use a new
stage for another attempt.

The result covers RPCs issued on one retained connection before and
after a controlled guest stop on a shared physical host. The cut happens
between completed requests. Replacement, writes under loss, interrupted
RPCs, independent host failure and power loss require separate trials.
