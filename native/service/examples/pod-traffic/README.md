# Foreground CAS traffic during pod replacement

Run the client inside the disposable k3s guest, independently of the
router pod. It uses the smoke test's 128 KiB guest-load-v1 payloads.
Build and test it on Linux with cached dependencies.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --example pod-traffic
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --example pod-traffic
```

Seed and verify indices 0 through 31 through the router before starting
the client. Keep a supervised forward on guest loopback and recreate it
on the same port if replacement removes the forwarded pod. The client
always uses 127.0.0.1. Choose an unused first write index of at least 48.
Use a private scratch directory and an initially absent stop file.

```sh
timeout -k 2s 115s pod-traffic "$PORT" 1024 90 "$SCRATCH/stop" \
  >"$SCRATCH/traffic.jsonl" 2>"$SCRATCH/traffic.stderr" &
traffic_pid=$!
```

Wait for `ready` and the first `ack`. Replace the target pod and
restore the forward if needed. Record pod UIDs and replacement milestones
independently. For an observed outage, require a foreground `transport`
or `deadline` attempt during the fault, a later `read_recovered`, and
an on-time `ack` after recovery. Match its index to a write `attempt` with
`outcome="ok"`. A brief restart can fit between probes.
Once you have the foreground evidence, request the final audit.

```sh
touch "$SCRATCH/stop"
wait "$traffic_pid"
```

Require process success, `summary.passed=true`, and matching
acknowledgement and final audit counts. Retain the receipts on failure.
Use a separate trial from the fixed 48-object smoke run. An acknowledged
degraded write can add a repair obligation.

## Limits and receipts

The client has an 8-second startup budget, a 1–90 second traffic window,
and a 12-second final audit budget. Each connect and RPC uses at most
one second and respects the phase deadline. It runs one request at a
time, with at most 180 traffic rounds at least 500 ms apart. Each round
reads two 16-object seed batches. It attempts at most 128 singleton
writes, or 16 MiB of logical uploads, and continues seed reads after the
write cap. The stop file is checked between rounds and before writes.

Every JSONL record carries `schema=forge-pod-traffic-v1` and monotonic
microseconds `t_us` since process start.

- `attempt` records phase, operation, outcome, gRPC code and elapsed
  validation or connection time. The summary keeps on-time, late and
  failed samples separately, with nearest-rank p50, p95 and p99.
- `write_begin` records the intended index and digest before sending.
  Only an exact successful singleton reply produces a flushed `ack`
  containing index, SHA-256 and size. A reply validated at or after the
  deadline produces a write `attempt` with `outcome="late"` followed by an
  ordinary `ack`. It counts in the acknowledgement total and full survival
  audit. Only on-time writes qualify for the foreground witness.
  `unacknowledged` or a `write_begin` without a subsequent outcome marks
  an unknown result.
  The server may have stored those bytes. The client skips that index
  in the audit and never resends it.
- `readback` confirms an acknowledged write byte for byte. A readback
  interrupted by a transient fault stays pending across reconnects and
  is tried again before another fresh write.
- `read_recovered` closes an outage after a complete successful
  foreground seed sweep. The observed interval begins at the first
  transport or deadline failure. Capacity refusals count separately.
- `traffic_stopped` marks the end of foreground work. The audit opens
  a fresh channel and verifies all seeds and ledger entries, including
  writes whose immediate readback was interrupted. `summary` reports
  the verdict, counts and latency aggregates.

The in-memory ledger survives channel reconnects. The flushed receipts
let the controller retain it outside the process and require external
persistence for a power-loss test. The final audit checks routed bytes.
Physical replicas, repair drain and volume identity require separate
controller and direct-owner checks.
