# Repair missing copies on a live mirror

A failed upload can leave a verified copy without an entry in the durable repair queue. An operator can sweep the current group's inventory while the router runs. The sweep can also restore two missing copies from one healthy source. It cannot recover a digest absent from every inventory, replace a corrupt copy or certify that an action's dependencies are complete.

Use the original, trusted local directories. Enable `FORGE_PREFILL_SOURCE=1` on all three standard owners of the group. Check [live owner identities](HEALTH.md) and obtain the current membership generation and zero-based group. For example, to visit up to 32 rows in group 0 at generation 1, run the following command on the router host.

    forge-service reconcile "$ACTION_DIR" 1 0 32 start

A successful invocation prints `scanned` distinct inventory rows, `verified` current assignments, `repaired` missing replicas written and reread, `logical_bytes` verified once per current digest and `next_cursor`. Repeat with the returned cursor in place of `start` until the cursor is `done`. A page may consist entirely of historical copies. The command skips these to avoid reversing [historical removal](RECLAIM.md). Repeat from the beginning for each group.

## Progress and recovery

The command takes a shared placement lock and validates membership. It requests one ordered page of at most 128 entries per owner. A page ends no later than the earliest final key of a nonterminal input page, so entries not yet visible in the other lists remain eligible. A checksum ties the exclusive cursor to the group, membership and digest. Treat a saved cursor as operator-controlled progress only. Start again after a topology change. A concurrent insert behind the cursor may require a subsequent full pass.

All three owners must respond. For each selected key the command reads and verifies every present replica before writing any missing copy. It checks every replacement by reading it back. A failed command may have restored earlier copies. Preserve the input cursor, address the reported failure and retry. Repeating a completed page verifies existing data again. Reconciliation leaves router repair records for the router to verify and retire independently.

## Limits

Each invocation visits 1–128 rows at the operator's chosen limit, or fewer at the end or the 64 MiB logical byte ceiling. It processes one digest at a time with one source buffer of at most 16 MiB, streaming verification of all subsequent copies, plus transport overhead. It waits one millisecond per current digest plus its size at 32 MiB/s before dispatch. Verification reads, writes and rereads can transfer several times the logical byte count. These limits apply per process. Run one sweep at a time and watch foreground latency and capacity. An interrupted sweep does not roll back writes. A long page can delay placement changes.

## Verification

Run from the repository root on Linux. Cargo builds the service and the test uses disposable stores on one host.

```sh
cargo test --locked --manifest-path native/service/Cargo.toml --test reconcile_contract
```

The Rust test seeds 132 distinct objects with one copy each. It sorts the independently generated digests to verify exact per-owner placement after the first page, tail repair and idempotent replay. It also requires exit code 1, empty stdout and the matching stderr diagnostic for wrong generation, malformed cursors, invalid row limits, reordered membership, a same-port substitute and a corrupt replica. The original owner must reopen on the same port with an existing store. [Reconciliation contract test](../native/service/tests/reconcile_contract.rs)

In the historical ARM64 Linux run, the Node wire fixture seeded 132 distinct objects with exactly one copy each across three owners. A 128-row page restored 256 missing copies and the final four rows restored eight more. Replaying both pages wrote zero copies. A corrupt third member stopped repair of that digest before a missing second copy was filled. This test measures correctness with tiny inputs. It does not establish repair throughput or storage durability.
