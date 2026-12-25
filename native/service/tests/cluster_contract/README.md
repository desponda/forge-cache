# Static cluster runner parity

Run from the repository root on Linux against the locked dependency set.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test cluster_contract
```

Compare the same source revision and service profile against the legacy runner
in both its normal and closed-output modes during parity review. The Rust
suite uses the Cargo-built service and starts only loopback children in a
private disposable directory.

| Legacy JavaScript phase | Rust assertions |
| --- | --- |
| First enrollment and membership recovery in `run` | `startup.rs` exercises overlapping ports, failed first discovery, a copied owner identity, reversed staged and accepted layouts, a recursive router, a retaining owner, torn and absent membership, enrollment refusal, corrupt placement on router and repair startup, and successful restored startup. `strict_reopen` and `membership_rollback` separately exercise reopen-only and rollback rules. |
| `run`, `outage` and `partialCommit` | `mirrors.rs` checks direct and routed results for partial presence, repair counts, malformed items interleaved with valid responses, exact action records, full/ranged/EOF ByteStream reads, strict query status, and action rejection and preservation on a partial commit. It returns the missing owner on the same port and verifies the retry. `cluster_matrix` covers the broader strict/two-ack multi-group batch outage ledger and swapped identities. |
| `replaceMember` and `corruptReplicas` | `mirrors.rs` exercises fresh and retired volumes at the pinned port, live locks and wrong survivor, union of distinct survivor-only objects, direct verification on the replacement, failure to repair corrupt payloads without altering the segment, verified fallback, and no frame when every copy is corrupt. `range_framing` separately injects malformed frames and failed trailers. |
| `mirrorRestarts` | `mirrors.rs` distinguishes two physical stream commits from a completed upload with durable debt, requires exact size on acknowledgement, rejects new operations with two owners down, and checks the returning owner's bytes before reading through the restarted router. `wave_integrity` and `repair_contracts` cover parallel dispatch and the repair backlog across restart. |
| `mirrorReads` | `mirrors.rs` reads owner metrics for every RPC and requires the same exact three-owner cycle twice for both unary and stream reads. It checks a read behind a missing replica and a stopped replica, then requires corruption to win over ordinary misses. |
| `growth(false)`, `growth(true)` | `growth.rs` preserves the fixed workload, preview weights and partition counts, copied object and byte totals, cursor budget and no-op replay, exact catch-up count, invalid or locked sources/stages, historical copies on all nine owners, both action results and old/new-group replacement across restart. `growth_outage`, `prefill_policy`, `maintenance_lifecycle` and `repeated_growth` cover failure and placement sequences beyond this workload. |
| `--closed-output` | `growth.rs` deliberately fills an anonymous pipe before launching the command. While stdout is blocked, a reclaim preview must acquire the placement, action and all owner locks and see the exact generation. Closing the reader must yield a committed-generation diagnostic for grow, finish-growth, and both rebuilds. Inspect and plan must surface the broken report. The recovered generation is reopened and its payloads and actions checked. |

The launch arguments and one-line success banner of the JavaScript runner
are runner-specific. Both modes are selected by named Rust tests. The prefill
observations are launched alongside read and action RPCs and do not establish
sustained overlap. The tests inject process loss and corrupt only stopped
fixtures. They do not measure power loss, physical storage or network costs.

The runner installs SIGINT and SIGTERM listeners before admitting each case. An interrupt unwinds the active scenario so its process guards can reap the services and the blocked writer. Queued cases refuse to launch another topology. A forced SIGKILL bypasses user-space cleanup. Use only disposable test directories.


The test target admits one topology at a time. It uses the existing process
supervisor for services and the bounded native command collector for CLI
reports. The blocked-output witness uses a directly reaped child and a
pipe filled within 4 MiB. The largest client fixture is 3 MiB plus 17 bytes,
with at most one active streamed upload from that caller and incremental
response checking.
