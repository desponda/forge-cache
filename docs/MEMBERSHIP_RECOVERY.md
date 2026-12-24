# Membership recovery checks

The router reads committed membership from `members.v1`. A publication writes `members.pending`, syncs it, renames it, then syncs the directory. The immutable `placement.v1` supplies the base port order. The committed membership binds that order, the generation, member identities and weighted placement history. See [weighted growth](VERIFICATION.md#weighted-growth) and [mirror replacement](VERIFICATION.md#replacing-a-mirror).

## Reproduce

From the repository root on Linux with the locked dependencies cached, run the binary's focused tests.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::members::tests
```

| Boundary | Expected observation |
| --- | --- |
| Truncated committed file | Each proper prefix of the v1 and grown v2 fixtures, including an empty file, is rejected by both readers. A missing committed file is also rejected. Neither reader falls back to the intact staging file. |
| Failure before or after syncing the staged file | An error before rename leaves the old bytes and identity order authoritative. The complete staged file stays unreferenced. Retry replaces staging and commits the larger layout. |
| Failure before or after syncing the directory | An error after rename leaves the complete new generation visible to an immediate reopen on the running host. The staging name is gone. The caller must inspect the committed generation before retrying. |
| Retired member on a reused port | Reopening a grown layout after replacing one identity produces the new pin for that slot. In-process owner admission rejects the retired identity with gRPC `UNAVAILABLE` before dispatch, and the replacement reaches dispatch. |

The tests use deterministic identities and disposable directories. The admission test calls the production layer in process without opening a listener. The sync errors bracket real sync calls, but the test keeps the host and filesystem running. The post-rename result covers visible state and says nothing about which name survives a power cut before directory sync.

The unmodified sources passed offline test compilation and Clippy for `aarch64-unknown-linux-gnu` with rustc 1.101.0 (`4fe83d837`). The focused suite ran on ARM64 macOS in a disposable source copy that enabled the segment module and disabled the Linux-only abstract repair-status socket outside the tested path. All three original and four added tests passed there. Linux runtime and persistent-volume recovery remain unverified by this experiment.

## Known rollback limit

Run the single characterization test with the same command and replace the filter with `complete_pre_append_backup_restores_old_routing_on_restart`. The fixture saves the intact one-group generation, commits generation 2 with an equal-weight second group, and simulates reopening after restoring the saved membership. The reopened file passes validation and supplies generation 1 and the original ports. A bucket that had moved to the new group is routed to the old group again.

The router checks requested ports against the reopened membership. The expanded list would fail that check against the restored file, while the old list would match. This test stops at membership and placement. It establishes the routing change. If newer objects exist exclusively on the appended group, the old map can miss them. Payload integrity or physical loss is outside the fixture.

The checksum establishes internal consistency. The only generation record loaded at startup comes from the restored file, so it supplies no independent freshness check. Before automating authority restoration, require a durable record of the last accepted generation and its membership fingerprint outside the authority's restore boundary. Startup should refuse an older generation or a conflicting fingerprint for the current generation. A publication protocol must define how to reconcile the two records after an interruption and keep the highest committed generation recoverable. This follows the restore limit already recorded in the [production requirements](PRODUCTION.md).
