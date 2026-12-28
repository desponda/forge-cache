# One-copy outage and cold return with Bazel

This optional offline trial runs two edges (slots 1–2), two CAS owners
(3–4), two action shards (5–6), and a real Bazel client (7) on seven Linux
guests. Slot 7 reaches the two edges through its loopback ports 19000 and
19001 and the private guest LAN. The [base rehearsal](../README.md)
describes the boot and network contract.

| Boot and client mode | Edge 1 local / remote | Edge 2 local / remote |
| --- | ---: | ---: |
| Fresh, seed | 2 / 0 | 0 / 2 |
| Cold reopen, warm | 0 / 2 | 0 / 2 |
| Same reopen boot, down | 1 / 1 | 1 / 1 |
| Cold restored, return | 0 / 2 | 0 / 2 |

Each build has a fresh output base, two `cp` genrules and four checked
output files. Only the seed build on edge 1 and the two outage builds
enable uploads. After the warm pair, the host force-stops CAS slot 3
and waits for both edges to confirm closure of its route before allowing
the outage pair. The affected action must rebuild and the healthy action
must still hit on both edges. The client checks output sizes and SHA-256
digests, action identities and execution-log outcomes. During the outage
it joins each upload warning to one ByteStream Write record from Bazel
7.6.1's separate gRPC log by exact digest and size. Each pair requires
the stopped shard and terminal `UNAVAILABLE` with `owner unavailable`.
The affected output must appear in this set. The console can omit gRPC
causes, so a console warning alone cannot establish a refusal.

## Prepare the offline inputs

Use Apple silicon with macOS 14 or later, an installed Apple SDK and
Swift, Rust with the `aarch64-unknown-linux-musl` target, and cached Cargo
dependencies and service build tools. Budget 10 guest vCPUs and
7,680 MiB of guest RAM plus host overhead. Allow space on APFS for seven
768 MiB ext4 images (5.25 GiB logical), staged inputs, build outputs and
logs. Actual clone allocation depends on writes.

- Set `BOOT` and `EMPTY` as in the [base setup](../README.md#reproduce-on-apple-silicon).
  `BOOT` holds `Image` (up to 48 MiB) and `initrd` (up to 16 MiB).
  The initramfs needs the documented BusyBox applets plus `tar -xzf` and
  `chroot`. Put the never-mounted 805,306,368-byte ext4 template on the
  same APFS volume as the trial. The runner attaches only clones and
  reuses those exact seven images on all three boots. Slot 7 keeps its
  workspace and evidence on the original ext4 scratch disk.
- Stage a trusted Debian arm64 userspace as `rootfs.tgz`. Use a prepared
  Linux root tree with Bash 4+, GNU coreutils (including `timeout` and
  `cp`), `cmp`, `grep`, and the ELF loader and runtime libraries for
  standalone Bazel. The two genrules need no compiler or fetched
  workspace dependencies. The archive must unpack directly at the
  chroot root, with real `proc`, `sys` and `dev` directories and no
  existing `tools` or `scratch` directories. On Linux, with any runtime
  mounts detached from the prepared tree, use
  `tar --numeric-owner -czf "$ROOTFS" -C "$DEBIAN_ROOT" .` with
  `ROOTFS` outside that tree. Record the base provenance and trusted
  SHA-256 as `ROOTFS_SHA256`. The archive may be at most 128 MiB compressed.
  Its expanded tree and copied tools must fit together in 640 MiB of tmpfs.
- Set `BAZEL_ARM64` to an offline copy of standalone
  `bazel-7.6.1-linux-arm64` from the release path used by the
  [repository tool installer](../../../../.devcontainer/install-tools.sh).
  Verify the pinned digest below. The wrapper stages the executable as
  `/host/bazel` and the archive as `/host/rootfs.tgz`.

## Build, run and replay

From the reviewed checkout, use Bash at the repository root. Set
`BOOT`, `EMPTY`, `ROOTFS`, `BAZEL_ARM64` and `APFS_SCRATCH` to absolute
paths. `APFS_SCRATCH` is an existing private directory on the template's
volume. Use the recorded `ROOTFS_SHA256`.

```bash
set -euo pipefail
umask 077
: "${BOOT:?}" "${EMPTY:?}" "${ROOTFS:?}" "${ROOTFS_SHA256:?}" \
  "${BAZEL_ARM64:?}" "${APFS_SCRATCH:?}"
lab=test/guest/disposable
work=$(mktemp -d "$APFS_SCRATCH/forge-bazel.XXXXXXXX")
mkdir "$work/bundle" "$work/stock"
cp "$ROOTFS" "$work/bundle/rootfs.tgz"
cp "$BAZEL_ARM64" "$work/bundle/bazel"
printf '%s  %s\n' \
  2d86d36db0c9af15747ff02a80e6db11a45d68f868ea8f62f489505c474f0099 bazel \
  "$ROOTFS_SHA256" rootfs.tgz > "$work/bundle/inputs.sha256"
(cd "$work/bundle" && shasum -a 256 -c inputs.sha256)

sh "$lab/tests/bazel.sh"
rustc --test --edition 2024 -D warnings "$lab/bazel/refusal.rs" -o "$work/refusal-test"
"$work/refusal-test"
bash "$lab/build.sh" "$work/tools"
export CARGO_TARGET_DIR="$work/target"
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld
cargo build --locked --offline --release --manifest-path native/service/Cargo.toml \
  --target aarch64-unknown-linux-musl --bin forge-service --example quorum-probe
release="$work/target/aarch64-unknown-linux-musl/release"
cp "$release/forge-service" "$release/examples/quorum-probe" "$work/stock/"
git rev-parse HEAD > "$work/stock/source-commit"
(cd "$work/stock" && shasum -a 256 forge-service quorum-probe > SHA256SUMS)

EXPECTED_REVISION=$(cat "$work/stock/source-commit")
trial_output=$work/trial.stdout
bash "$lab/rehearse.sh" "$work/trial" "$work/tools" "$work/stock" \
  "$BOOT" "$EMPTY" --bazel "$work/bundle" "$EXPECTED_REVISION" | tee "$trial_output"
PREBOOT_SHA256=$(awk -v expected="revision=$EXPECTED_REVISION" '
  $1=="FORGE_DISPOSABLE_BAZEL_PREBOOT" {
    if (++count != 1 || $2 !~ /^sha256=[0-9a-f]+$/ || $3 != expected) bad=1
    else { sub(/^sha256=/, "", $2); value=$2 }
  }
  END { if (count != 1 || bad) exit 1; print value }
' "$trial_output")
sh "$lab/bazel/verify.sh" "$work/trial" "$EXPECTED_REVISION" "$PREBOOT_SHA256"
```

The `--bazel` launcher requires the expected 40-digit service revision.
Before starting guests it prints one `FORGE_DISPOSABLE_BAZEL_PREBOOT`
receipt containing the SHA-256 of `inputs.sha256` and that revision. Retain
both values outside the trial directory. The launcher checks copied files
against their supplied boot, bundle, stock and tool manifests before the
first boot and confirms the preboot manifest digest around each phase.
`verify.sh` requires both retained values and rejects a revision or manifest
digest mismatch. A digest recomputed from an archived manifest is only a
consistency check, not an independent preboot receipt.

The wrapper runs the three boots with a 250-second host deadline per boot
and up to 100 seconds per client batch. Require exit zero and
`FORGE_DISPOSABLE_BAZEL_TRANSCRIPT_PASS`. The offline transcript check
validates bounded manifests, boot and disk identities, the pinned roster,
cut and route gates, READY layout hashes derived from the canonical member
roster, the pinned Bazel 7.6.1 bytes, and exact Bazel receipts.
It checks sealed host and guest transcripts. The live client validates
build outputs, execution logs and per-transfer RPC records before emitting
its receipt. The raw console and gRPC logs stay on the slot 7 disk for
independent review. Only slot 3 on reopen may omit
a clean exit. Synthetic transcript controls run without guests.
Retain the trial directory, including all three phase logs, markers and
manifests, and the slot 7 image with its build evidence. Preserve a failed
trial and retry only in a new directory.

This is a controlled CAS guest stop on one physical host. It exercises
subsequent builds after both routes close and a cold return of the
original disk. It does not measure interrupted transfers, network black
holes, physical host independence or production throughput.

## Grow through two live appends

Use the same preparation and select `--bazel-live` in place of
`--bazel`. The new profile boots nine guests and reuses their original
disks on four boots. Slots 8 and 9 are prebooted empty CAS candidates
on ports 19103 and 19104. The client at slot 7 still uses
`grpc://127.0.0.1:19000` and `grpc://127.0.0.1:19001` on the isolated LAN.
The two action shards stay on slots 5 and 6. Budget 12 guest vCPUs,
6,784 MiB of guest RAM plus host overhead, and nine APFS clones of the
same 768 MiB ext4 template. Run one heavy VM group at a time.

```bash
"$work/tools/host" --live-self-test
bash "$lab/rehearse.sh" "$work/live-trial" "$work/tools" "$work/stock" \
  "$BOOT" "$EMPTY" --bazel-live "$work/bundle" "$EXPECTED_REVISION" | tee "$trial_output"
# Extract PREBOOT_SHA256 from this invocation as above.
sh "$lab/bazel/verify.sh" "$work/live-trial" "$EXPECTED_REVISION" "$PREBOOT_SHA256" --live
```

The launcher and stock service can be built separately. Record both
revisions and use the stock service revision as `EXPECTED_REVISION`.
Retain the operator preboot digest copied from stdout, the sealed
manifests, host and guest logs, and the client disk. Replay of the live
transcript uses the signed Apple silicon host tool verified against
the original input manifest.

| Boot | Bazel and placement evidence |
| --- | --- |
| Fresh | Gen 0, seed two actions through edge 1, then hit both through edge 2. |
| Reopen | Both edges hit both actions. Hard-stop CAS slot 3 while the client is between batches. Each edge must then hit the healthy action, rebuild the affected action and report only counted uploads refused on slot 3. |
| Restored | Reattach the original CAS disk and confirm both warm actions at gen 0. During the first append, build the intermediate action through active edge 1 and read it through prepared edge 2. During the second append, read the original and intermediate actions through both edges with uploads off. Both edges verify each active head before the next change. |
| Steady | Cold reopen the four-CAS roster and both action shards. Read all three actions through both edges from fresh output bases with uploads off. |

The host verifies the canonical generation 0, 1 and 2 receipts,
including the ordered v2 history widths 2, 3 and 4. It transfers the
first active edge's report before opening each Bazel window and holds
the follower's activation until the client completes that batch.
The original and intermediate output bytes and their producing action
identities are checked on every build. Only slot 3 on the outage boot
can omit clean shutdown. The repeated growth test runs after a cold
return of the original CAS. No client RPC is deliberately in flight at
the cut. Build outcomes come from the execution logs and exact output checks.
Refusal counts come from the separate joined transfer evidence for the
subsequent builds.
The trial does not establish live owner reattachment, behavior during
an interrupted RPC, multi-host resilience, or throughput.
