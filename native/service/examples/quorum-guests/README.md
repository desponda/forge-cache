# Quorum guest receipt verifier

## Seven-guest fixed placement

Run after the fresh and strict-reopen phases have finished. Supply the directory containing their saved logs.

```sh
CARGO_BUILD_JOBS=1 cargo run --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example quorum-guests -- "$ROOT"
```

Each phase has `node1.log` through `node7.log` and `host.log`. Node 1 is the router guest, nodes 2–4 are owners, and nodes 5–7 are voters. Each node log starts with Linux ARM64 `uname -a`, then `id=N groups=2 boot=UUID` and the expected IPv4 address rows for its slot. Each log ends with its only `FORGE_VM_EXIT=0` line. All 14 boot IDs must differ and every kernel preamble must agree. Host logs contain two `LAN sent=N dropped=N retries=N` rows in launcher order. The checker retains raw counts, including nonzero drops and retries. Logs must be regular files of at most 64 KiB.

The router log records the same `CONFIG_SHA256=<lowercase SHA-256>` in both phases before the first probe. The checker reconciles the exact fresh and reopen probe sequence, including minority refusal, recovery, owner loss, missing cohorts and verified byte totals. It requires the raw catalog audit of 24 records and 5,620 action bytes at the same revision in each phase before the reopen publication race. The race requires eight agreed outcomes and permits either router to win any round. The subsequent audit requires 178 exact catalog rows and a revision advance of 96, one transaction for each new blob key or action mutation. Replay compares each router's ordered winner sequence with the catalog audit by round and validates the existing aggregate counts against those sequences. Owner and voter logs independently record readiness, the planned loss and rejoin transitions, and completion. Each voter stop must have a `VOTER_EXIT` receipt in the corresponding transition. Fresh voters 1 and 2 require KILL status 137 within 5 seconds. All six final stops require TERM status 0 or 143 within 18 seconds. The verifier parses guest uptime in centiseconds, checks monotonic order within each guest, and retains every signal, status, start, end and elapsed time in its JSON result.

Each owner log includes direct postflight probes on port 19090 after its serving phase. The first verifies the 24 original records on all three owners. The second verifies all 24 unpublished companion records on owners 1 and 2 and their absence on owner 3. Reopen requires three additional exact reads of eight records per range on each owner, covering every race payload. Each owner reports the original storage pin on strict reopen. Every direct pin must match the corresponding slot in the audited catalog configuration. These postflight rows establish exact local service reads from the pinned owner after its strict store restart. A future offline extent or block audit can emit a separate phase-and-slot receipt keyed by that owner pin and boot ID without extending the router probe sequence.

The example reads only saved receipts and never starts guests or contacts a service. The launcher establishes fault timing and device assignments. This is evidence for the isolated local lab and does not establish behavior across physical hosts or power-loss durability.

## Ten-guest owner and voter outage

Use a capture from the [combined outage profile](../../../../test/guest/quorum-growth/vm/OUTAGE.md).
Run the explicit `outage` subcommand after both phases finish.

```sh
CARGO_BUILD_JOBS=1 cargo run --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example quorum-guests -- outage "$ROOT"
```

`ROOT` contains `fresh/` and `reopen/`, with `node1.log` through `node10.log`
and `host.log` in each. Node 1 is the control guest, nodes 2–7 are owners
and nodes 8–10 are voters. All 22 files must be regular files, with a final
newline and at most 64 KiB each. Each guest log must begin with the same
Linux ARM64 kernel preamble and end with `FORGE_VM_EXIT=0`. Every guest
boot ID must be unique. The launcher writes exactly three rows to
`host.log` in network slot order after the guests stop.

```text
LAN phase=PHASE boot=UUID slot=SLOT sent=N dropped=N retries=N
```

Use the directory name (`fresh` or `reopen`), the matched control guest's
`CONTROL_READY` boot UUID and the one-based network slot (1 through 3).
The verifier rejects swapped phases, wrong boot IDs, reordered or missing
slots, zero sends and nonzero drops. It reports all three counters.

Replay requires the exact fresh control event order and all 33 outage
probe records. It checks the independent per-item identity, lane, CAS and
action acknowledgements, opposite-router readback, and positive overlap
between the first CAS writes. The catalog keeps six repair obligations
across both router replacements at the same snapshot revision. After the
owner returns, debt retires and all 27 active copies verify before voter
rejoin. The returning role processes must have new process identities on
their original guest boots. Voter identities must agree across both boots.

Cold verification requires the nine `OUTAGE_DISK` receipts to name the
correct role, slot and prior fresh boot. The fresh `OUTAGE_CATALOG` and
`OUTAGE_COPIES` summaries bind the cold status and direct copy results to
the exact CONFIG revision, accounting and ordered pins from the fresh
run. The bootstrap hash must match, and both cold routes must verify the
same nine objects and actions. Earlier captures from this outage profile
lack those fresh summaries and disk witnesses and are rejected.

A successful replay prints one JSON object with schema
`forge-quorum-outage-guests-v1`, `unique_boots: 20`, `matched_role_disks: 9`,
the kernel preamble, and `fresh_lan` and `reopen_lan` counter arrays. `audit`
contains the bootstrap fingerprint, catalog revision, CAS overlap in
microseconds, repair counts before and after router replacement and before
voter rejoin, and verified object, action, route and copy counts. Invalid
or incomplete evidence produces a diagnostic on stderr and a nonzero exit.

The reader checks saved evidence offline. Disk matching checks the
guest-written volume receipts. Keep the launcher's slot-to-image map for
the actual attachment record. The launcher supplies the phase and network
association and coordinates the control and role events. Offline replay
checks these associations and ordering within each log. Separate guest
clocks cannot establish a total order. Timing establishes overlap between client
CAS calls in the fixture. It cannot establish simultaneous disk writes,
physical-device performance or independent-host recovery.

## Ten-guest pending destination loss

Use the [pending-loss launcher and audit instructions](../../../../test/guest/quorum-growth/vm/OUTAGE.md#pending-destination-loss-during-prepare).
Run `quorum-guests pending ROOT` with both phase directories. The v2
verdict matches the launcher boot IDs in slot order, the same ten image
files across boots and the four role transition witnesses recorded before
confirmation. It also checks the nine guest volume receipts and the
controller's fresh and cold probes. The original launcher stdout is
trusted input. Keep historical runs on `pending-legacy ROOT`; those
captures lack the host-to-role provenance required by v2.

## Host replay with cached Rust crates

On a non-Linux host such as macOS, use a small manifest pointing to the
same reader source with the locked `serde_json` and `sha2` versions. The
reader runs without a guest or service process. On Linux use the service
manifest above, which also includes `rustix` for opening files.

```sh
reader=$(mktemp -d)
cat >"$reader/Cargo.toml" <<EOF
[package]
name = "quorum-guests-host"
version = "0.0.0"
edition = "2024"

[[bin]]
name = "quorum-guests"
path = "$PWD/native/service/examples/quorum-guests.rs"

[dependencies]
serde_json = "=1.0.157"
sha2 = "=0.10.9"
EOF
CARGO_BUILD_JOBS=1 cargo generate-lockfile --offline --manifest-path "$reader/Cargo.toml"
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path "$reader/Cargo.toml"
CARGO_BUILD_JOBS=1 cargo run --locked --offline --manifest-path "$reader/Cargo.toml" -- "$ROOT"
```

Use `-- outage "$ROOT"` for the combined outage capture or
`-- pending "$ROOT"` for a pending destination loss capture.

## Saved local replay

These captures exercise the earlier receipt contract. The current checker
requires configured pins, ordered router winners, a post-race catalog
audit and direct race reads.

| Capture | Verified result |
| --- | --- |
| labB | All 14 guest logs passed. Both audits reported revision 98. The eight post-reopen race rounds split 4–4 with zero contention retries. Fresh LAN counts were 131,151 and 57,480 sent. Reopen counts were 73,165 and 42,379 sent. Both LAN rows in both phases reported zero drops and retries. |
| labA | Rejected at fresh voter 3. Its log recorded an etcd TERM timeout followed by VM exit status 1. |

The labB voter timing evidence is preserved below in seconds. The verifier additionally reports the original uptime ticks and exit status for each event.

| Phase | Voter | KILL elapsed | TERM elapsed |
| --- | ---: | ---: | ---: |
| Fresh | 1 | 0.10 | 7.05 |
| Fresh | 2 | 0.11 | 1.04 |
| Fresh | 3 | | 1.22 |
| Reopen | 1 | | 1.12 |
| Reopen | 2 | | 7.11 |
| Reopen | 3 | | 1.12 |

## Expansion traffic across four fresh plans

Use the [capture and replay instructions](../../../../test/guest/quorum-growth/vm/TRAFFIC.md#replay-a-complete-measurement).
The `traffic` subcommand compares two initial states with and without
destination-local verification. Pass the directory holding `initial0/`,
`initial1/`, `present0/` and `present1/`. Each contains ten guest logs
and the three-network launcher receipt. The 64 KiB regular-file bound
applies independently to each log.

The JSON report includes workload hashes, the four sets of link deltas
and totals, sample timing in centiseconds, placement revisions and
postflight coverage. Each direction is counted at the control guest only.
The verifier checks the raw counters and guest lifecycle. The host
launcher supplies physical volume assignments and switch topology.
