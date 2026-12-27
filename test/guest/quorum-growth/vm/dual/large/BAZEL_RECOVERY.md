# Bazel hit through a live owner repair

The [shared large-file lab](README.md) can run a real offline Bazel 7.6.1
build against both router pools. A fresh client must download the expected
output while one storage VM is stopped, before the host may restart it.
All twelve guests run on one Apple Silicon host. This optional probe keeps
the original live-repair scenario available separately.

## Stage and run

Use the prerequisites and environment from the parent large-file guide, including
`SCRATCH`, `BOOT`, `ETCD`, `TEMPLATES`, and the shared `LOCK`. Build the
`guest-lab` ARM64 service and dual tools there. The host needs at least
16 GiB RAM. Keep at least 3.5 GiB free on the APFS scratch volume at stage
and before the run, and 1 GiB before each guest phase. The controller guest
gets 3 vCPUs and 2 GiB RAM for this pilot. The Bazel JVM is capped at 512 MiB.

`KIT_BIN` must already contain the locally available `bazel` and
`rootfs.tgz` files. Staging checks these exact assets and requires an ARM64
Linux Bazel binary. No downloads or installs take place.

| Staged input | Bytes | SHA-256 |
| --- | ---: | --- |
| Bazel 7.6.1 ARM64 Linux | 56,211,933 | `2d86d36db0c9af15747ff02a80e6db11a45d68f868ea8f62f489505c474f0099` |
| Debian ARM64 rootfs archive | 29,936,675 | `a91d5a93010193712d346d761372b7c9db6dfcf093893161c64ca107f05914f2` |
| Generated offline fixture | 16,777,253 | `34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3` |

Keep `rustc` on PATH at stage time. The host and the Linux client share a
Rust pattern generator. The stage checks the output against the fixed digest
above. Preserve failed logs and use a new trial directory for each attempt.

Stage, run and replay from the repository root.

```sh
(
  set -eu
  dual=test/guest/quorum-growth/vm/dual
  trial="$SCRATCH/bazel-live-repair"
  "$dual/stage.sh" --large-bazel-live-repair "$KIT_BIN" "$trial" \
    "$SCRATCH/stock" "$BOOT" "$ETCD" "$TEMPLATES" "$SCRATCH/dual-tools"
  "$dual/run.sh" --bazel-live-repair "$trial" "$LOCK"
  "$dual/verify.sh" --bazel-live-repair "$trial"
)
```

The stage is additive to the existing large live-repair profile. Its selector,
Bazel binary, Debian ARM64 rootfs, fixture, scripts and pin file are hashed in
both the input and live-repair manifests. Before guest launch, the runner
requires a completed, independently verified `fresh` and `reopen` pair. It
holds the shared worker lock across all three phases. `verify.sh` only checks
saved inputs and transcripts without booting guests. Preserve the whole
trial directory and logs, especially after a failure.

## Evidence order and stop conditions

In the third phase the controller first unpacks the pinned rootfs on its own
ext4 disk, then runs a bounded offline preflight. It seeds one action and
auxiliary CAS receipts against router A with uploads enabled, and proves a
warm hit against router B with uploads disabled. These checks require the
exact fixture bytes and digest, a remote-hit execution record, unchanged
placement, and unchanged artifact receipt across the warm read. The fixture
and execution evidence remain under `/data/bazel-hit`. Only each phase's
fresh Bazel output base is removed. At least 512 MiB must be free before rootfs
preparation and 96 MiB between builds. The script checks that at least
96 MiB remains after each probe. The individual Bazel command is bounded to
65 seconds and the rootfs extraction to 45 seconds.

The client then holds two downloads open, one per router. With both prefixes
and a relay traffic witness recorded, the host stops owner 4 (guest slot 5,
port 19104). Both downloads must finish and a separate upload must receive
acknowledgements from the two other owners.
The catalog must show exactly one repair ticket for the new object at the
same placement. The pilot then makes one outage hit attempt against router A
while both owner-4 routes remain closed. The harness invokes Bazel once
without retrying the build. The evidence does not count internal RPC
retries. The controller requires the exact hit and unchanged ticket
before it allows the owner to rejoin.

After that receipt, the original owner restarts on its original disk. Strict
reopen must report its prior pin. The host restores its routes only after the
rejoin witness. The controller polls the same ticket to zero, checks the
original direct-copy proof, and only then runs the final hit through router B.
The warm, outage and repaired invocations must each report the expected
remote hit and exact output. The committed placement and artifact blob
receipt remain unchanged, and catalog counts must match at each checked cut.
The outage has one bounded Bazel invocation and no harness retry. A missing
phase, wrong runner count, receipt change, premature rejoin, stale pin, or
debt that does not drain fails the trial.

The pilot live-repair phase and outer timeout are each 980 seconds, with a
950-second guest-controller deadline. The post-degraded rejoin window is
bounded to 193 seconds. The client total is 301 seconds. These are harness
deadlines, not recovery SLOs. The ordinary `--live-repair` mode remains the
stock scenario with its 240-second phase deadline and without Bazel probes.
Do not substitute it for `--bazel-live-repair`, or combine this selector
with the separate loss or disk-replacement modes.

## Reading failures and limits

Require exit zero and `DUAL_BAZEL_LIVE_REPAIR_VERIFIED` from the saved-evidence
check. During diagnosis, inspect `live-repair/host.err`, then
`live-repair/host.running` if present, and the per-guest `node*.log` files.
`node5-rejoin.log` records the restarted owner. A successful host phase
renames `host.running` to `host.log`. Keep the failed stage unchanged and
stage a new directory for another attempt.

This is one synthetic offline Bazel action and one 16 MiB-plus fixture on a
single physical host. It is not a throughput, cache-economics, production
availability, independent-host, power-loss, or general Bazel workload result.
It does not prove arbitrary mid-RPC retries, disk replacement, or recovery
with fewer than two owner acknowledgements. See the [recorded run](../../../../../../docs/VERIFICATION.md#bazel-during-live-repair).
