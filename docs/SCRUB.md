# Check live replica integrity

`scrub` reads a bounded page of immutable CAS objects and checks each current digest independently on all three pinned owners. Run it from the router host against an enrolled action directory. Enable `FORGE_PREFILL_SOURCE=1` on the three standard owners of the group and restart them before the walk. The router can continue serving traffic. Use [live owner identities](HEALTH.md) to find the committed generation and zero-based group.

```sh
forge-service scrub "$ACTION_DIR" 1 0 128 start
```

The arguments after the action directory are the generation, group, row limit (1–128) and cursor. Pass `start` for the first call. Pass each returned `next_cursor` into the next call for the same group and generation. Stop at `done`. The cursor is exclusive and its checksum binds the operation, group and committed membership. Start again after a membership change. A scrub cursor cannot continue a [reconciliation](RECONCILE.md) sweep.

## Results and retry

A repair writer can briefly block an inventory read, even on a full
volume. On the exact `Unavailable` response `store busy`, scrub retries
only that pinned owner's inventory at the same exclusive cursor, up to
15 times within the original five seconds. The delays are 25 ms, 50 ms
and then 100 ms per retry. Completed pages stay in memory. A different
error, a stale identity or exhausted retries still fail the page. There
is no retry for payload reads or for the mutating reconciliation walk.

A copy outside the current placement is historical only if this group previously owned that digest. An unexpected placement aborts the page without a cursor. Check volume identities and the write path before retrying. Scrub never deletes an unexpected copy.

A complete page exits successfully and prints one version-1 JSON object, including when it finds damaged or missing copies. Check `findings` to determine whether intervention is needed.

| Field | Meaning |
| --- | --- |
| `generation`, `group` | Committed generation as a decimal string and zero-based group. |
| `scanned`, `checked`, `historical` | Distinct ordered inventory rows visited, current digests checked on all three members, and obsolete assignments skipped. |
| `logical_bytes` | Declared payload bytes for the checked current digests, counted once per digest. Missing and corrupt copies still consume this budget. |
| `replicas` | One entry per committed port, with verified, missing and corrupt copy counts. |
| `findings` | One entry per affected digest, with its `hash`, `size`, and the `missing_ports` and `corrupt_ports` arrays. |
| `next_cursor` | The next exclusive cursor, or `done` when the page reaches the end. |

Verification uses the complete ByteStream read, including stream completion, length and SHA-256 checks. `NOT_FOUND` is a missing copy. `DATA_LOSS` indicates that integrity verification failed. A non-integrity RPC error, an unavailable inventory or a timeout exits nonzero with a diagnostic on standard error and no report or continuation. Preserve the input cursor and retry after the owner recovers. Scrub leaves payloads, indexes, repair obligations and membership unchanged. Review the findings before choosing any recovery operation. Reconciliation can fill a missing copy when a healthy source exists and no present copy is corrupt.

The three inventories come from independent live revisions. A digest absent from all three inventories is invisible, and an insert behind a cursor can require another pass. The walk skips historical assignments and does not cover actions or unused segment regions. These limits apply even when a complete pass has no findings.

## Resource bounds

Each invocation takes a shared placement lock and merges one bounded inventory page per owner. It visits at most 128 distinct rows and charges at most 64 MiB once per current digest. Three healthy copies of this volume require at most 192 MiB of payload reads. By default, scrub reads one copy at a time and reuses one object buffer of up to 16 MiB. [Opt-in parallel reads](SCRUB_LOAD.md#opt-in-and-bounds) keep the same aggregate client payload buffer limit. Scrub retains at most one finding per visited row. Each current digest waits one millisecond plus its size at 32 MiB/s logical before dispatch. Each peer read has a five-second ceiling and the asynchronous invocation has a 45-second deadline. Local synchronous filesystem operations and owner-side storage stalls can outlive a request deadline. Use smaller pages if the deadline expires. Run one operator sweep at a time and watch foreground latency.

## Verification

Run from the repository root on Linux. The fault fixture forwards an explicitly set `FORGE_SCRUB_PARALLEL` to the scrub command. Use `0` for serial reads or `1` to verify the same contract with parallel reads.

```sh
cargo test --locked --manifest-path native/service/Cargo.toml --bin=forge-service replica_walk_byte_limit
cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service scrub_inventory_tolerates
cargo test --locked --manifest-path native/service/Cargo.toml --test outage_scrub
FORGE_SCRUB_PARALLEL=0 cargo test --locked --manifest-path native/service/Cargo.toml --test scrub_contract
FORGE_SCRUB_PARALLEL=1 cargo test --locked --manifest-path native/service/Cargo.toml --test scrub_contract
cargo test --locked --manifest-path native/service/Cargo.toml --test reconcile_contract
```

The budget test checks a continuation at exactly 64 MiB with historical rows on both pages. The live fixture expects a corrupt copy, a missing copy and a verified copy of one digest, followed by a fully verified digest. It compares payload and index files and membership bytes before and after scrubbing. It checks operation-specific, stale and wrong-group cursors, an invalid row limit, a stopped owner and a substituted identity. Refusals must exit with code 1, a diagnostic on stderr and empty stdout. Recovery must resume the same page. After stopped growth, it checks that a historical-only page advances even when the old payload is damaged, and verifies those digests through the current group. A misplaced digest in a group that never owned it must also fail. The reconciliation fixture exercises the shared walk with repair enabled. [Scrub contract test](../native/service/tests/scrub_contract.rs)
