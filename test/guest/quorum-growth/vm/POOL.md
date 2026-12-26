# Shared-listener pool during the ten-guest outage

This variant of the [combined outage drill](OUTAGE.md) uses the Linux
`quorum-pool` worker supervisor. It exercises six pinned owners and three
voters on their own guests and retained ext4 volumes. The control guest
uses two router workers on `127.0.0.1:19000`, with 32 MiB of CAS RAM per
worker and second-hit admission.

Build the service and probe for the architecture of the Linux guest.
Use the resulting binaries in both phases.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example quorum-growth-probe
sh test/guest/quorum-growth/test-outage-evidence.sh
```

1. Stage the fresh and reopen directories as in [OUTAGE.md](OUTAGE.md),
   using this revision's copies of all guest scripts. In each phase,
   create the empty, read-only `bin/pooled-mode` next to `bin/outage-mode`
   before launching. Leave `pending-order` and `traffic-plan` absent.
   Build and sign the checked-in launcher as in [OUTAGE.md](OUTAGE.md).
   The pooled marker selects the launcher mode. Use `./scale 3` in each
   phase and keep its stdout as `host.log`. The launcher records the
   boot identity and file identity of each attached disk before releasing
   the guests.
2. Run the fresh phase. Wait for all ten guests to report readiness
   before publishing `go`. Keep the standard owner and voter stop and
   rejoin confirmations. The fresh control guest runs
   `sh /host/growth.sh guest-pool-repair`. Require its normal combined
   outage receipts plus a successful `pool_respawn` JSON record before
   `CONTROL_COMPLETE`. The two concurrent outage lanes must both report
   port 19000. Keep the console and `/data/evidence` on failure.
3. After clean shutdown, boot the same ten disks in their original slots.
   The control guest's `reopen.sh` reuses the bootstrap and the committed
   topology, starts the same pool configuration, verifies all nine
   objects and actions through the stable endpoint, then verifies 27
   exact copies directly through the pinned owners. Require new boot
   identities, the original role disks, zero repair debt, identical
   committed CONFIG and the same successful shutdown as in the original
   outage drill.

The pool reports readiness only after both children start. While owner 6
and voter 3 are still down, the probe reads existing ID 255, signals one
original worker via a pidfd, waits for a different PID in that worker
slot, and reads ID 255 again via the original port. It checks the
supervisor and sibling process identities and the inherited socket at
both ends of the fault. The eight outage writes and six outstanding
repair rows are checked separately. After the owner returns, the drill
requires repair to zero with the third voter still down.

The two client lanes use separate channels on one endpoint. The listener
chooses which worker accepts each connection. The recorded reads bracket
replacement and allow a fresh channel after it. They provide no
measurement of RPC interruption or latency during the worker fault.

On Linux, pass the paired phase directories to the offline verifier.
It checks the host's ten ordered disk attachments,
twenty distinct boot identities, the live owner and voter witnesses,
the shared-endpoint receipts, and the six repair rows before and after
worker replacement. It also matches the catalog and active copies
across boots.

```sh
CARGO_BUILD_JOBS=1 cargo run --locked --offline \
  --manifest-path native/service/Cargo.toml --example quorum-guests -- pooled-outage "$ROOT"
```

## Observed paired run

Harness revision `53a78f50` passed both phases on one Apple Silicon
host with ten isolated Linux guests. The Linux service and probe were
the unchanged ARM64 musl development binaries built at `4a0d680e`.
The two earlier fresh attempts ended after the six-row debt audit.
The diagnostic attempt captured only one original worker-ready line
through the stderr pipe, and the probe refused to signal a worker.
Bounded regular-file capture let the probe verify both original workers
and the replacement in the next run.

The paired verifier matched all ten original files across twenty boot
identities and checked all four owner and voter outage witnesses. It
confirmed eight outage writes and their actions, unchanged debt of six
across replacement, and zero debt after owner rejoin while the third
voter was down. Reopen verified nine objects and actions on both client
channels and 27 direct copies. All guests exited cleanly and the six
bridge receipts reported zero drops. Re-running the verifier produced
the same report. This was a correctness run on one physical host.
