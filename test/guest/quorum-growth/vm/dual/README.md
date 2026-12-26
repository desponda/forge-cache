# Dual-router guest failure and cold reopen

This offline rehearsal extends the [ten-guest pool drill](../POOL.md).
It exercises six owners, three voters, one control guest and two separate
router guests on one Apple Silicon host. The control guest owns the stable
client address and fixed forwarding paths. Each router guest runs a stock
two-worker `quorum-pool`. The host uses private UNIX datagram socketpairs
for guest networking. No guest uses a host network interface, a default
route or an external endpoint.

For large outputs, use the [shared large-file run](large/README.md).
It uses the same topology with a different catalog and explicit owner
profile. It verifies committed placement and cold reopen. Use the standard
run below for the router crash and retry.

## Prepare inputs from a clean checkout

Use macOS 14 or newer with a local Apple SDK and Virtualization entitlement,
`/usr/bin/timeout`, and the stock zsh and Bash shipped with macOS. Reserve
10.125 GiB of configured guest RAM plus host overhead, 18 configured guest
vCPUs, and at least 1.3 GiB of free physical scratch before launch.
Staging checks for 1.2 GB free. The twelve sparse images expose 9 GiB of
logical space. Reserve separate space for offline build artifacts.

Prepare the existing ARM64 Alpine/BusyBox guest `Image` and `initrd` using
the [parent boot contract](../../README.md#ten-guest-topology). The initrd
must mount the `tests` virtiofs tag read-only at `/host`, invoke `sh
/host/run.sh`, emit its final `FORGE_VM_EXIT=N` line to the serial console,
and power off. It supplies an executable RAM-backed tmpfs at `/tmp`
and leaves mounting `/dev/vda` at `/data` to the guest runner.
Supply static ARM64 etcd and etcdctl 3.7.5, an already populated Rust
cache, and an installed `aarch64-unknown-linux-musl` Rust target.

Give the stage twelve distinct, never-mounted 768 MiB sparse ext4 files,
`node1/disk.img` through `node12/disk.img`. Place them on the same APFS
volume as the trial. If making templates on a Linux preparation machine,
run ext4 creation only on new regular image files in disposable scratch.
The launcher requires independent clones and refuses hard-linked disks.
Template files stay untouched and the cold phase reuses the twelve fresh
phase clones in their original slots.

From the repository root, set `SCRATCH` to an existing private APFS
scratch directory, `BOOT` to the directory holding the kernel and initrd,
`ETCD` to the directory holding both etcd binaries, `TEMPLATES` to the
image template directory, and `LOCK` to the existing shared worker lock
file used by all local guest runners. Use this checkout for the harness.
To repeat the measured configuration, build the stock service and probe
from the public revision below. Its `native` tree matches the measured
source. To test a new service use that clean checkout for `STOCK_SOURCE`
and record the new revision and binary digests. The macOS cross-build
uses Clang and ar for the SHA-256 assembly dependency.

```sh
dual=test/guest/quorum-growth/vm/dual
STOCK_SOURCE="$SCRATCH/stock-source"
git worktree add --detach "$STOCK_SOURCE" 199ef5ee6392911c1096867261e5d4efde9d564e
test "$(git -C "$STOCK_SOURCE" rev-parse HEAD:native)" = 830cea331c9d16299bc563b97d6304c490415fa8
stock="$SCRATCH/stock"
mkdir "$stock"
CC_aarch64_unknown_linux_musl=clang AR_aarch64_unknown_linux_musl=ar \
  CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 \
  CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld \
  cargo build --locked --offline --release --target aarch64-unknown-linux-musl \
  --manifest-path "$STOCK_SOURCE/native/service/Cargo.toml" --features guest-lab \
  --target-dir "$SCRATCH/service-target" --bin forge-service --example quorum-growth-probe
toolchain="$SCRATCH/service-target/aarch64-unknown-linux-musl/release"
install -m 0555 "$toolchain/forge-service" "$toolchain/examples/quorum-growth-probe" "$stock/"
git -C "$STOCK_SOURCE" rev-parse HEAD >"$stock/source-commit"
(cd "$stock" && shasum -a 256 forge-service quorum-growth-probe >SHA256SUMS)

"$dual/build.sh" "$SCRATCH/dual-tools"
"$dual/stage.sh" "$SCRATCH/trial" "$stock" "$BOOT" "$ETCD" "$TEMPLATES" "$SCRATCH/dual-tools"
test "$(df -Pk "$SCRATCH" | awk 'NR == 2 {print $4}')" -ge 1363149
"$dual/run.sh" "$SCRATCH/trial" "$LOCK"
```

The stage records the declared stock revision and hashes both binaries,
the launcher, boot inputs and every staged script. The guest tools use
the [existing service dependency versions](../../../../../native/service/Cargo.lock)
through a separate, locked offline build. Each guest copies its required
executables to the initrd's existing `/tmp` tmpfs. The staged manifest
pins each length and SHA-256 digest.
All selected copies must verify within one 20-second startup budget
before the role can start. Voter membership probes and in-boot service
restarts use the same verified local files. The runner
checks staged hashes before each phase, holds the shared lock across both
phases and waits at most 720 seconds to acquire it. Use a new stage for
each attempt. Keep the failed stage, partial host and guest logs, and disks.

## Required receipt

1. The stock probe acknowledges fixture ID 255 before append. The client
   holds 16,384 verified HTTP/2 DATA bytes while withholding stream credit
   on a B connection. The host pauses A's supervisor, verifies its original
   surviving worker, and force-stops B. Once B is stopped, the relay closes
   the original B connection. The client observes a transport failure and
   issues one fresh read from offset zero to the same address. It verifies
   all 131,072 bytes and exactly one successful gRPC trailer. The relay
   selects a backend before forwarding any request bytes and has no
   request replay path. Front accepts have their own consecutive sequence.
   The original fence and the retry's terminal record must be unique,
   with no accepted or refused connection intervening.
2. The original worker on A serves the retry and one new CAS and action
   for ID 254 while CONFIG is still pending. Verify six exact direct CAS
   copies and the same pending revision before A resumes its supervisor.
   The stock append commits generation 2 while B remains down.
3. Stop owner 6 and voter 3 as processes. With the remaining two voters,
   require eight CAS and eight action acknowledgements with exact
   readback and first-write overlap. Match the six repair rows and blob
   receipts at a common catalog cut. Strictly reopen owner 6, drain six
   repairs to zero, and verify every current copy before voter 3 rejoins.
4. Reboot all twelve original disks. Require new guest boot identities,
   unchanged bootstrap, CONFIG revision, six storage pins, three voter
   identities and zero debt. Each router independently checks all ten
   objects and actions. The direct oracle verifies 30 active copies and
   3,932,160 bytes per phase, including eight objects assigned to the new
   group.

The phase deadline is 310 seconds with up to five seconds for teardown.
The external kill deadline is 330 seconds. B force-stop has eight seconds.
The held read and retry each use a ten-second RPC budget. The host caps
each serial transcript at 1 MiB. Each relay caps concurrent connections
at 32 and lifetime accepts at 512. Physical writes to sparse images
depend on the guests and filesystem. Keep physical scratch available
through both phases.

```sh
"$dual/verify.sh" "$SCRATCH/trial"
sh test/guest/quorum-growth/test-outage-evidence.sh
sh "$dual/tests/stage-tools.sh"
"$SCRATCH/dual-tools/dual-host" self-test
"$dual/tests/transcripts.sh" "$SCRATCH/dual-tools/dual-host"
test_dir=$(mktemp -d "$SCRATCH/dual-test.XXXXXX")
DUAL_TEST_TMP="$test_dir" CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path "$dual/tools/Cargo.toml" --target-dir "$SCRATCH/dual-tools/target"
rmdir "$test_dir"
```

After serial EOF the host records each disk slot's boot identity and
console digest. Replay checks all 24 receipts and matches the exact
per-role executable witnesses to the staged manifest before each role's
readiness line. It also checks the consecutive B-to-A connections and
their terminal records, the outage rows, the exact placement cut and the
cold-copy summary. Past runs require their staged verifier. The
transcript tests generate their own positive and negative inputs using
the parent outage receipt fixtures. No VM is needed for
these checks.

## Measured pair

The original local build of `forge-service` and `quorum-growth-probe`
used the `native` tree pinned above, with `guest-lab`, `--release` and
the ARM64 musl target. This directory contains the tested launcher,
guest scripts, Rust client, relay and verifier. Only the guide changed
between that test and integration. These were the measured stock binary
digests. A rebuild should report its own digests:

```text
64db62418af2a573f62c201296ea9d3217e89cab53179afab7395a73cdc8ef72  forge-service
f7e143619682417bdee2c10f90a38d771ed396eb1c55d7a28cd8cdd5be295770  quorum-growth-probe
```

One Apple Silicon host with 12 CPU cores and 24 GB RAM ran all twelve
Alpine ARM64 7.3.9-0-virt guests with etcd 3.7.5. The control guest and
both routers each had three vCPUs and 1.5 GiB RAM. The other nine guests
each had one vCPU and 640 MiB RAM. Guest-local executable copies totaled
about 313 MiB in fresh and 323 MiB in reopen within the configured guest
RAM. These are file sizes, and peak guest memory was unmeasured.

| Observation | Measured result |
| --- | --- |
| Phase duration, including guest boot and shutdown | 15.829 s fresh and 12.334 s reopen |
| Evidence binding | 24 console receipts and 48 executable receipts, 23 fresh and 25 reopen |
| Held read and retry | 16,384 wire bytes on B before interruption, then one verified 131,072-byte read through A |
| Pending write | Six verified copies before activation |
| Owner and voter outage | Eight CAS and action acknowledgements with readback, 105,672 µs first-write overlap, debt drained from six to zero |
| Cold reopen | Same twelve images and owner and voter pins, CONFIG revision 9, ten objects and actions, 30 active copies per phase |
| Scratch allocation | 118,996 KiB before boot and 139,328 KiB at the highest one-second sample |

The sampled stage growth was 20,332 KiB (19.9 MiB). It covers allocated
blocks attributed to the trial directory. The host-wide peak and any
transient allocation between samples are unmeasured. The run acquired
the shared lock with 4,801,340 KiB free, using an operator-side
1,800-second lock wait. Phase deadlines were unchanged.

The preceding harness had two startup failures on
separate disposable stages. The first stopped before fresh readiness
when five owners and all three voters received `Permission denied`
executing the stock binaries from `/host`. The retry passed fresh in
23.346 s with all 12 console receipts and 30 direct copies. During cold
startup, one owner and one voter received the same denial before
readiness. The affected binaries matched the bytes and host modes that
had run successfully in other guests. The underlying virtiofs execution
denial remains unexplained. The successful pair extended the
controller's verified guest-local copy path to every role. Earlier
transcripts remain replayable with their staged verifiers.

An earlier prototype with a different stock build also passed both
phases, with one read retry and 30 direct copies after reopen. Its
failed attempts exposed an idle relay replay, buffered readiness
logging and an audit mode variable collision. The loopback regression
and bounded relay logs cover those fixture faults.

The measured pair used synthetic CAS and ActionCache requests during
prepared placement. The copy worker starts after the observed write.
The physical host, client relay and control gateway remain shared.
Physical host loss, power-loss durability, Bazel build completion,
writes during the copy walk and performance under load remain outside
this trial.
