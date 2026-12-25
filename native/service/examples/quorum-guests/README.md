# Seven-guest quorum receipt verifier

Run after the fresh and strict-reopen phases have finished. Supply the directory containing their saved logs.

```sh
CARGO_BUILD_JOBS=1 cargo run --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example quorum-guests -- "$ROOT"
```

Each phase has `node1.log` through `node7.log` and `host.log`. Node 1 is the router guest, nodes 2–4 are owners, and nodes 5–7 are voters. Each node log starts with `id=N groups=2 boot=UUID` and ends with its only `FORGE_VM_EXIT=0` line. All 14 boot IDs must differ. Host logs contain two `LAN sent=N dropped=N retries=N` rows in launcher order. The checker retains raw counts, including nonzero drops and retries. Logs must be regular files of at most 64 KiB.

The router log records the same `CONFIG_SHA256=<lowercase SHA-256>` in both phases before the first probe. The checker reconciles the exact fresh and reopen probe sequence, including minority refusal, recovery, owner loss, missing cohorts and verified byte totals. It requires the raw catalog audit of 24 records and 5,620 action bytes in each phase, before the reopen publication race. The race requires eight agreed outcomes and permits either router to win any round. Owner and voter logs independently record readiness, the planned loss and rejoin transitions, and completion.

Each owner log includes two direct postflight probes on port 19090 after its serving phase. The first verifies the 24 original records on all three owners. The second verifies all 24 unpublished companion records on owners 1 and 2 and their absence on owner 3. Each owner reports the original storage pin on strict reopen, and all three pins must be distinct. These postflight rows establish exact local service reads from the pinned owner after its strict store restart. A future offline extent or block audit can emit a separate phase-and-slot receipt keyed by that owner pin and boot ID without extending the router probe sequence.

The example reads only saved receipts and never starts guests or contacts a service. The launcher establishes fault timing and device assignments. This is evidence for the isolated local lab and does not establish behavior across physical hosts or power-loss durability.
