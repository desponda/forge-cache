# Finite membership cutover invariants

[`native/examples/cutover_oracle.rs`](../native/examples/cutover_oracle.rs) exhaustively explores a bounded abstract model of one static CAS membership replacement. Old membership epoch 1 is `{A, B, C}`. Owner `C` is offline. Candidate membership epoch 2 is `{A, B, D}`. An existing acknowledged object is present on the old members; one new object is inserted after a prefill cursor has passed its key.

Run the model and its tests without optional storage features:

```sh
cargo run --offline --locked --no-default-features --manifest-path native/Cargo.toml --example cutover_oracle
cargo test --offline --locked --no-default-features --manifest-path native/Cargo.toml --example cutover_oracle
```

## Counterexample to prefill then flip

The finite counterexample is:

1. Prefill copies the existing prefix to `D` and advances past the new object's key.
2. A CAS is published to and acknowledged by `{A, B, C}` after the cursor passed.
3. `C` goes offline.
4. Membership flips to `{A, B, D}` without catch-up.

The CAS was acknowledged, but its bytes are absent on replacement `D`. The new placement therefore fails the model's all-current-member completeness condition. The model reports the exact missing replacement copy; it does not claim that every read would immediately fail because `A` and `B` still have the data.

## Safe protocol properties modeled

The explorer enumerates event interleavings for these rules:

- During the transition, a new CAS is dual-written to surviving `A`, surviving `B`, and candidate `D`. Its client acknowledgment is withheld until the new membership is committed and all three current members contain it.
- A bounded prefill copies existing data. Authoritative reconciliation reads the survivor union `{A, B}` and repairs `D`, so it catches the insert that landed behind the prefill cursor.
- Membership epoch 2 is the durable cutover point. The overlapping owner write fence advances to epoch 2 with that switch. A delayed epoch-1 request arriving afterward is rejected.
- A router crash before cutover leaves epoch 1 authoritative. Restart clears the model's scan and reconciliation completion flags, requiring prefill and reconciliation again. A crash after cutover preserves epoch 2; the client can retry acknowledgment only after the new-member condition holds.
- `C` is unavailable throughout. The modeled cutover replaces it rather than waiting for it to return.

The state space is finite: two membership epochs, one fixed offline owner, one pre-existing object, one concurrent insert, at most one router crash/restart, and one delayed old-epoch write. The current run explores 168 distinct states, including 12 states after acknowledgment. Tests assert that all explored acknowledged states have the object on `{A, B, D}` and that the safe protocol can reach acknowledgment after recovery and reject a delayed old write.

## Assumptions and limits

This is a proposed safety model, not a description or proof of the current router implementation. Each modeled publication, reconciliation, fence update, membership switch, crash, and acknowledgment is an atomic abstract transition. Reconciliation is authoritative over `{A, B}` and completes before the switch; dual-write admission remains active while reconciliation is in progress. The model assumes the membership record and epoch fence have a durable, ordered commit relation. It does not model storage sync failures, torn membership files, concurrent routers, multiple simultaneous inserts, content corruption, client retries with changed bytes, network partitions, partial action-index updates, or actual process and filesystem behavior.

The model establishes only finite-state safety under those assumptions. It does not establish that the implementation enforces the transitions, that replicas persist data before acknowledging, that epoch fencing reaches every write path, or that cutover is available or timely during an outage. Production still requires measured recovery with persistent volumes, interrupted writes, stale routers, one unavailable owner, sustained concurrent arrivals, and verification of every acknowledged digest after restart and reconciliation. The model does not replace the production gates in [PRODUCTION.md](PRODUCTION.md).
