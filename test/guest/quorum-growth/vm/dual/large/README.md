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
