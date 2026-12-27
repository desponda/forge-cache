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
