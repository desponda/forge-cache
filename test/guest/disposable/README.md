# One-copy cache across six Linux guests

This optional offline trial checks whether two independent frontends retain
useful cache hits when a whole action shard disappears. For the smaller
single-kernel test, see [action shards](../../disposable-cache/action-shards.sh).

| Slots | Process | Local port | vCPU and memory per guest |
| --- | --- | --- | --- |
| 1 and 2 | Frontend, with the test client on 1 | 19000 | 2 and 1,024 MiB |
| 3 and 4 | One-copy CAS owners | 19101, 19102 | 1 and 640 MiB |
| 5 and 6 | Action shards | 19201, 19202 | 1 and 640 MiB |

Each guest has its own kernel, boot ID and writable ext4 image. The host
connects one NIC per guest to an isolated virtual LAN. Slot `N` uses
`02:46:43:00:01:0N` and `203.0.113.1N/24`. The guest refuses a default
route. A fixed [test relay](relay.rs) joins loopback endpoints across
the LAN. The client reaches edge 2 on local port 19001. The service
binaries and their storage formats are unchanged.

## Reproduce on Apple silicon

Use a trusted checkout, macOS 14 or later with Virtualization support,
the Apple command line tools with Swift, Rust with the
`aarch64-unknown-linux-musl` standard library, the service build
prerequisites and a populated Cargo cache. Use an APFS scratch volume
with space for six 768 MiB clones and build output. The trial runs an
ad hoc signed local launcher. No machine images ship in the tree.

Provide a directory `BOOT` with regular files `Image` and `initrd`.
The [existing arm64 guest](../quorum-growth/README.md#ten-guest-topology)
supplies the boot contract. Here the host passes `forgeid` and
`forgephase`. The initrd runs `/forge-init` with procfs, sysfs,
devtmpfs, writable `/run` and an empty `/data` mount point. It mounts
the read-only virtiofs tag `tests` at `/host`, runs `sh /host/run.sh`,
prints `FORGE_VM_EXIT=` with the exit code to `hvc0` and powers off.
Include BusyBox with fractional sleep, timeout, ip, sha256sum, awk,
modprobe and matching virtio block, network, console, virtiofs and ext4
support. Do not stage the growth trial scripts in this share.

Set `EMPTY` to a new, never mounted, empty 805,306,368-byte ext4 **file**
on the same APFS volume. For example, on a Linux scratch filesystem use
`truncate -s 768M empty.img` in a new empty directory and
`mkfs.ext4 -q -F empty.img`. Copy that file to the host. The runner
only attaches fresh clones. Keep all inputs private and stable for the
entire run. Use absolute paths.

Run in Bash at the repository root from a clean reviewed revision.

```sh
set -eu
umask 077
: "${BOOT:?}" "${EMPTY:?}"
work=$(mktemp -d "${TMPDIR:-/tmp}/forge-six.XXXXXXXX")
lab=test/guest/disposable
sh "$lab/tests/verify.sh"
bash "$lab/build.sh" "$work/tools"
export CARGO_TARGET_DIR="$work/target"
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld
cargo build --locked --offline --release --manifest-path native/service/Cargo.toml \
  --target aarch64-unknown-linux-musl --bin forge-service --example quorum-probe
release="$work/target/aarch64-unknown-linux-musl/release"
mkdir "$work/stock"
cp "$release/forge-service" "$release/examples/quorum-probe" "$work/stock/"
git rev-parse HEAD > "$work/stock/source-commit"
(cd "$work/stock" && shasum -a 256 forge-service quorum-probe > SHA256SUMS)
bash "$lab/rehearse.sh" "$work/trial" "$work/tools" "$work/stock" "$BOOT" "$EMPTY"
sh "$lab/verify.sh" "$work/trial"
```

## Acceptance

1. Seed four fixed actions through both edges, one for each combination
   of CAS and action owner. Check all four via **each** public edge
   and audit the bytes directly at their original pinned CAS owners.
2. Shut down cleanly and boot all six guests on their original images.
   Require new boot IDs, the same four pins and layout, and all eight
   public hits again with no new seeds.
3. Hard-stop slot 5. After the host confirms it stopped, close the
   route to it on both frontends. Wait for both acknowledgements before
   testing the same edges. Require two misses and two complete hits on
   each. The `action-miss` command issues only `GetActionResult` so a
   downstream transfer failure cannot pass as a miss. Require all four direct CAS audits again. Only the interrupted
   guest may omit a clean exit.

The fixed file sizes are 143,641, 156,056, 172,554 and 184,722 bytes.
The two public endpoints together verified 1,313,946 file bytes per
healthy phase and 657,220 after the cut. All four direct audits still
covered 656,973 bytes. Preserve `inputs.sha256`, the two
`evidence.sha256` files with their logs and staged inputs, and the
source commit. Check the final `FORGE_DISPOSABLE_GUEST_VERIFY_PASS`
line. A failed run retains its directory for diagnosis. Start a new
trial in a new destination.

This is a deterministic loss test on one physical computer. Both
relays explicitly refuse the failed route. It does not measure black
holes, latency during the interruption, return of the failed shard,
physical host independence, or performance at production scale.

## Build with one storage guest offline

The [seven-guest Bazel trial](bazel/README.md) runs the client on
its own guest through two fixed edges. It checks the affected rebuild
and healthy hit through both edges, then reopens the original disks
without reseeding. Its [nine-guest live variant](bazel/README.md#grow-through-two-live-appends)
also reads through staggered activation for two appends and a final
cold restart. Run these separately from the fleet trial.

## Optional seven-guest fleet growth

Use the same offline build and boot inputs from a revision that supports
fleet growth. In the setup above, replace the final rehearsal and replay
commands with this rehearsal. Use a new destination.

```sh
bash "$lab/rehearse.sh" "$work/fleet-trial" "$work/tools" "$work/stock" "$BOOT" "$EMPTY" --fleet
```

The wrapper runs `./host LAB fresh --fleet` and
`./host LAB reopen --fleet`. It reuses the seven original image clones
on reopen. Slot 7 adds one standard CAS owner at `203.0.113.17:19103`
with 1 vCPU and 640 MiB. Budget 9 guest vCPUs, 5,248 MiB of guest RAM
plus host overhead, and seven 768 MiB images (5.25 GiB logical) plus
tools, build output and logs. Actual APFS allocation depends on clone
writes. The 250-second host deadline per phase and private LAN still apply.

Each edge stores its own `/data/live` root on ext4. The host publishes
`/host/candidate` before `/host/members` after observing all five store
pins. The candidate stays outside the immutable base map. The host
transfers the root IDs through `/host/roots` and waits for matching fleet
digests and all seven readiness announcements before `/host/go`.

- Fresh boot seeds and audits the four original actions (`fleet-seed`).
  Slot 1 must refuse duplicate prepared reports and stay prepared before
  the host releases `/host/prepare-2`. Both prepared reports are saved as
  `/host/prepared-1` and `/host/prepared-2`.
- Slot 1 activates first. While slot 2 is still prepared, `fleet-mixed`
  publishes action 25 through slot 1, verifies it through both edges,
  and checks all three blobs directly at the new pin on port 19103.
  Action 25 stays on action shard 0 and covers 192,641 bytes. The host
  releases `/host/mixed` before slot 2 activates using `/host/active-1`
  and `/host/prepared-2`.
- On both boots, the host collects `/host/active-1` and
  `/host/active-2`. Both edges verify those reports before
  `/host/all-active`. The `fleet-active` and `fleet-reopen` probes check
  all five actions through both edges and directly audit their bytes at
  the original pins and the added pin. Cold reopen requires new boot IDs
  and uses the saved root IDs and fleet digest without rebinding or reseeding. Both boots require
  seven clean guest exits after `/host/finish`.

A missing report, wrong pin or fleet digest, failed byte check, or timeout
prevents acceptance. Keep the failed trial, its boot logs, staged reports
and manifests. Retry in a new trial directory. This fixture exercises
staggered activation and cold reopen on independent guest filesystems.
It keeps both action shards online and provides no evidence about host
loss, network partitions, or production throughput.

## Replace a lost CAS guest

This separate profile exercises [rolling roots](../../../docs/OWNER_ROTATION.md)
and needs a service revision that supports them. Use the same clean
checkout for the service, probe and launcher. The first two boots use seven
guests. The third attaches only the six survivors. Run the build and stock
preparation steps above once, then use a new lab directory.

```sh
sh "$lab/tests/rolling-verify.sh"
revision=$(git rev-parse HEAD)
bash "$lab/rehearse.sh" "$work/rolling" "$work/tools" "$work/stock" \
  "$BOOT" "$EMPTY" --rolling "$revision"
sh "$lab/rolling-verify.sh" "$work/rolling"
```

1. Enroll two roots. Seed four actions spanning the two action shards
   and the two CAS owners. Confirm each result at both frontends and
   audit its three blobs on the assigned owner.
2. Reopen the original disks. Check all four actions again before the
   host stops slot 3. After confirmation of the VM stop, both frontends
   close their local routes to 19101. Only IDs 1 and 8 can now miss.
   Activate the empty owner at 19103 with matching receipts on both roots.
   Seed only those two records and check all four again.
3. Reboot both frontends, both action shards and the two current CAS
   owners on their surviving disks. Leave slot 3 disconnected. Require
   the same generation and active reports. Without uploads, verify eight
   hits, all twelve blobs at the correct pins and their absence on the
   opposite pins. This checks where the fixture bytes live. It does not
   measure filesystem allocation or device write amplification.

Keep the input and evidence manifests with all three transcripts.
The runner compares the requested revision and input binaries before
launch. Build provenance still depends on a trusted local build. The
offline verifier checks each phase and transferred report. It rejects
omitted, reordered or duplicated probes, old boot IDs and wrong pins.
The cut occurs between requests on a single physical machine.
