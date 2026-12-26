# Retire one catalog action revision

This exact-revision command applies to standard catalogs; large catalogs
reject the generic operator role. For an active two-ack shared-large catalog,
use the separate [bounded action-pressure procedure](LARGE_ACTION_PRESSURE.md).

Use this explicit operator command to free one action slot and its encoded
payload bytes. Select an unneeded result from action inventory and record its
SHA-256 digest, digest size and **action modification revision**. Use the
revision of that action row, rather than the CONFIG, catalog, or creation
revision. The digest size identifies the action key. It is distinct from the
encoded result bytes charged to quota.

```sh
forge-service quorum-retire-action "$CONFIG" "$HASH" "$SIZE" "$ACTION_REVISION"
```

Use the enrolled bootstrap and acknowledgement policy. For a two-copy catalog,
set `FORGE_MIRROR_ACKS=2` as for the other operator commands. Retirement
requires an active placement. Finish or abort a prepared append and
complete any [member rebuild](QUORUM_REPLACE.md) first. After a placement
change, restart inventory and confirm the desired action revision.

The command checks the exact action revision, the pinned CONFIG value and
revision, and the usage revision in one transaction. It removes the action
and debits its count and bytes together. On confirmed success it prints
`retired action revision=REVISION`. Blob receipts, owner data and repair
obligations remain intact, including during a v3 receipt mark. If the
retired action referenced a marked receipt, follow the
[turnover checks](QUORUM_TURNOVER.md#mark-then-retire-or-cancel) at the
current CONFIG revision. Receipt retirement still needs a fresh scan
of all stored actions. Action retirement runs only on operator request.

A fresh lookup returns a cache miss after retirement until a publisher writes
a new result. A lookup that captured the prior result may still complete.
A previously returned result carries no lease on later CAS reads. An
update that wins the compare prevents removal of its newer revision, and an
update that publishes after retirement can recreate the action. Delete
conflicts return an error. Re-read inventory and reconsider the new action
before requesting another retirement.

## Operator sequence

Use a fresh `actions` inventory page, inspect the exact action identity, and
record that row's `sha256`, `size`, `mod_revision`, and `charged_bytes`. Do not
copy the top-level inventory `revision` or `placement_revision` into the
retirement command. The first three values are its arguments; `charged_bytes`
is the expected quota decrease. `result_bytes` is informational and
`record_bytes` includes seal overhead, so neither is the action-byte debit.
For a catalog with more rows, follow `next_cursor` until the intended row is
visible; a visible row from a historical continuation can already be stale.

Run `quorum-capacity` immediately before retirement and require a complete,
healthy sample for the active placement. Keep builds, publishes, growth
and turnover out of this accounting drill. Then issue one
`quorum-retire-action` with the exact row values. On confirmed success,
take a new capacity sample and restart actions inventory from `-`.
In a quiescent catalog, require action count to
decrease by one, `action_bytes.used` to decrease by exactly that row's
`charged_bytes`, and `receipts.used` to remain unchanged. Use a complete fresh
actions scan to confirm the selected `(sha256, size)` is absent. CAS quota is
accounting for receipt rows; this check does not prove physical owner bytes
were reclaimed. The real-router integration test below separately verifies
that the referenced CAS bytes remain readable on both routers and all owners.

If the command reports `action revision changed`, stop and get a new
inventory cut; do not reuse the saved revision. If a command times out or its
response is lost, do not retry it. Recheck capacity and inventory: an absent
row means the deletion may have committed, while a newer row requires a new
operator decision. An incomplete capacity report or a changed placement is a
stop condition. No etcd key editing is part of this procedure.

## Verification

Run the transaction tests from the checkout root:

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service catalog::operations::tests::retire_action
```

With `FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` set to absolute paths of
trusted local etcd and etcdctl 3.7.5 binaries, the disposable Linux fixture
creates its own three-voter catalog, three owners and two routers under a
temporary test root. It exercises stale and exact revisions, action-only
quota accounting, the lost-response case, strict owner reopen, republishing,
and CAS readback through both routers and on all three owners. It does not
start or modify an installed team-cache service.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact \
  retire_action::quorum_retire_action_checks_exact_revision_and_preserves_cas
```

For the separate pressure test, allow at least 1 GiB of free scratch
space under `TMPDIR`. This test starts disposable voters with a 128 MiB
backend quota each so they can reach Forge's 64 MiB action limit.
Use the same two binary paths as above.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact \
  retire_action::pressure::catalog_action_pressure
```

Both routers stay up. A 65th one-MiB result must fail until an exact
retirement releases one MiB. The second router retries that publication.
The test checks another result, the receipt and the bytes on all owners.
It does not require modifying an installed voter or increasing a live quota.
