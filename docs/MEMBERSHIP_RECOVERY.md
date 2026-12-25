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

## What a file checksum cannot detect

Run the single characterization test with the same command and replace the filter with `complete_pre_append_backup_restores_old_routing_on_restart`. The fixture saves the intact one-group generation, commits generation 2 with an equal-weight second group, and simulates reopening after restoring the saved membership. The reopened file passes validation and supplies generation 1 and the original ports. A bucket that had moved to the new group is routed to the old group again.

The router checks requested ports against the reopened membership. The expanded list would fail that check against the restored file, while the old list would match. This test stops at membership and placement. It establishes the routing change. If newer objects exist exclusively on the appended group, the old map can miss them. Payload integrity or physical loss is outside the fixture.

## Action database receipt

On startup, under the placement lock and with exclusive access to the action database, the router compares the generation and SHA-256 of the canonical membership encoding against one checksummed redb record. It rejects an older generation, a different fingerprint at the same generation and malformed records. Matching state requires no write. In ordinary startup mode it records an accepted higher generation with immediate durability before serving. The record is also checked during the storage audit. Enrolling a legacy action directory is refused if this record already exists.

Offline growth and replacement accept the prior generation before starting their transfer. They publish and sync membership before updating the receipt. A crash between the two can leave a newer membership file. Strict reopen refuses this mismatch. Keep the old writer fenced, verify the [mount and volume](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store) and check the intended generation, owner identities, known data and completed transfer against independent records. Only after that verification can an ordinary startup with the confirmed layout advance the receipt. Re-enable strict reopen for subsequent starts. An error after publication can mean that the change committed. Inspect the committed layout before retrying. Reclaim checks the receipt before applying removals. Read-only placement inspection still shows the contents of the file alone.

[Live growth](LIVE_GROWTH.md) first persists a checksummed prepare that binds the exact current and next receipts. A strict reopen finalizes that successor if the matching file was published. If the old file remains, the authority must durably discard the unfinished prepare before it can serve old-only writes. A subsequent restore of the prepared file by itself can no longer authorize the transition under strict reopen. Check both the committed layout and the external volume binding after an uncertain result.

    cargo test --offline --locked --manifest-path native/service/Cargo.toml --test membership_rollback

This single-host check relies on the current action database remaining intact. Ordinary startup initializes older installations without a receipt from the first accepted membership. Confirm the intended layout before upgrading. Restoring the action database and membership together, using an older binary, or losing the only authority defeats that protection. Older storage audits can reject the new table. Keep consistent backups. A production cutover still needs durable fencing across independent hosts.
