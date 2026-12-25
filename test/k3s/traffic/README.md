# Foreground traffic during storage pod loss and router restart

Run this opt-in drill in a fresh disposable four-guest K3s lab, inside
`forge-node1` with boot markers `forgeid=1 nodes=4`. It uses the private
links, preload-only images, retained local-path claims and two-ack router
from the [four-guest smoke fixture](../../../docs/K3S_REOPEN.md#four-guest-recovery).
Use the same [owner](../owners.yaml) and [router](../router.yaml)
manifests and keep the original directory layout when staging the
scripts. Use a fresh default namespace and exclusive control of the
lab. The driver uses the guest's K3s API on `https://127.0.0.1:6443`,
the host-network router on `127.0.0.1:19000` and the three private
owner links for the direct audit. It needs no forwarded port.

Build `forge-service`, `guest-load` and `guest-k3s` as in the smoke
guide. Build the [foreground client](../../../native/service/examples/pod-traffic/README.md)
with the same locked toolchain. Put `guest-k3s`, `guest-load` built with
`guest-lab`, `pod-traffic` and `timeout` with kill-after support
on the control guest's PATH. The preloaded image must contain
`forge-service` and `/usr/local/bin/guest-load`. The controller uses
shell utilities already needed by the smoke lab and `awk` for compact
receipt processing.

```sh
# In the disposable control guest, from the staged project root.
# EVIDENCE is an absolute new directory under an existing writable parent.
timeout -k 5 345 sh test/k3s/traffic/run.sh "$EVIDENCE"
```

Use the fixed fixture without running the 48-object smoke test first.
The driver creates the StatefulSets and claims and leaves them for
inspection. On failure, preserve the evidence and inspect the lab
before scaling any stopped role. Start a repeat from a fresh lab.
Keep raw logs private.

## Required observations

1. Require one healthy generation-1 group, zero repair debt, correct
   placement and stable claim bindings. Seed indices 0–31. Run the
   foreground client from index 1024 and wait for a verified read sweep,
   write acknowledgement and exact write readback. Record each running
   cache container's ID with its pod UID and require zero restarts.
2. Scale owner 3 to zero and confirm its pod is absent and its claim
   still bound. Require Forge health to identify port 19103 as the
   sole unavailable member. Fence the growing receipt log at its
   current complete line count. Require both seed read batches, a new
   write dispatch and acknowledgement, and its readback after that
   fence. An acknowledgement for a write started before the fence
   cannot satisfy the witness. Each acknowledgement must follow its
   matching raw write attempt, and the readback receipt must immediately
   follow a successful raw readback for that index. A validated late
   acknowledgement enters the survival audit without qualifying for the
   foreground witness. Check zero restarts and unchanged container IDs
   immediately before owner removal, at the absence fence and after the
   witness for the pods still serving. Stop the client by marker while
   owner 3 stays absent and require its fresh-channel audit to pass.
3. Read the durable repair count before restarting the router. It must
   include at least the acknowledged writes with the fenced read-and-
   write witness, and can include writes attempted around the loss or
   with an unknown client result. It cannot exceed the number of unique
   attempts. Stop the router with the foreground client already reaped.
   Record this separately as the intentional router gap and do not
   count it as a storage-tier outage. Start the replacement on the
   same claim and require a new pod UID and container ID, zero container
   restarts, the same generation and debt, and owner 3 still absent.
4. Before returning owner 3, verify the 32 seeds and **every** exact
   acknowledged index from the first client against the cold router
   using `guest-load verify`. Contiguous indices are combined into
   ranges, with gaps left by unacknowledged attempts preserved. Recheck
   that debt is unchanged and owner 3 is absent.
5. Restore owner 3 on the original binding with a new pod UID and
   container ID and zero restarts. Require all three owners healthy and
   debt zero. Verify the old ledger through the router. Then replay the
   32 seeds and each contiguous acknowledged range on every owner using
   [the direct audit](direct.sh). Confirm the same pod, container and
   volume identities across each direct read. Run another foreground
   cycle from index 2048. Require an exact
   read and write witness, a successful final audit, and full health
   with zero debt afterward. Recheck all four live pod and container
   identities against their respective baselines. These are status
   snapshots, so they do not observe the removed containers after deletion.

`timeline` identifies the control-plane boundaries. Each client
records JSONL and stderr. Its ledger CSV begins with the attempted,
acknowledged, fenced acknowledged and unacknowledged counts, followed
by acknowledged `index,sha256` records. Separate health, debt,
placement, binding, container status and readback receipts allow checks
against the observed states. A failed or incomplete phase stops the trial.

The traffic client stays active across storage pod scale-down. It stops
before the planned router replacement. The cold check establishes
readability after the gap. It cannot establish availability during it.
The repair count probe retries only an empty response accompanied by
the exact busy diagnostic, up to five attempts with 250 ms pauses.
The first valid count is binding during the cold verification.

The additional read-only `guest-load verify-owner PORT FIRST COUNT` mode
requires the `guest-lab` build and runs on the control guest. It binds
the source of each request to the paired address on the existing
private link. Ports 19101, 19102 and 19103 select 192.0.2.2, 192.0.2.6
and 192.0.2.10, respectively. The client regenerates every expected blob
and validates the reply. Each direct receipt records the source,
destination and owner port. The range audit requires the exact ordered
set of acknowledged indices, including any gaps. Keep `direct.summary.json` alongside the
per-owner receipts and claim observations. A successful live owner read
cannot establish power-loss durability. The guests share one physical
failure domain.

## Offline checks

```sh
sh -n test/k3s/traffic/run.sh
cargo build --locked --offline --manifest-path native/service/Cargo.toml --example guest-k3s
PATH="$PWD/native/service/target/debug/examples:$PATH" sh test/k3s/traffic/test-ledger.sh
sh test/k3s/traffic/test-status.sh
sh test/k3s/traffic/test-direct.sh
```

The Rust reader checks at most 1,997 complete JSON lines of up to 8,192
bytes each. This covers 180 rounds of up to 11 events including reconnects,
plus startup, the stop marker, the final audit and summary. The reader
rejects duplicate fields and regenerates the expected
digest for each dispatched write independently of the traffic client.
The tests check the raw attempt-to-receipt sequence, rejected or missing
readbacks, conflicting outcomes, late acknowledgements, cold audit batches
and transcript ordering. Local status fixtures check nonzero restarts,
container substitutions, conflicting pod UIDs and changed volume bindings.
