# Retire one catalog action revision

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
requires an active placement. Finish or abort a prepared append before
attempting it.

The command checks the exact action revision, the pinned CONFIG value and
revision, and the usage revision in one transaction. It removes the action
and debits its count and bytes together. On confirmed success it prints
`retired action revision=REVISION`. Blob receipts, owner data and repair
obligations remain intact. There is no scheduled or pressure-triggered removal.

A fresh lookup returns a cache miss after retirement until a publisher writes
a new result. A lookup that captured the prior result may still complete. An
update that wins the compare prevents removal of its newer revision, and an
update that publishes after retirement can recreate the action. Delete
conflicts return an error. Re-read inventory and reconsider the new action
before requesting another retirement.

If the command disconnects or times out, observe the action again through a
healthy catalog before acting. An absent row may mean the deletion committed.
A newer row needs a new explicit operator decision. The command sends the
mutation once and never retries it to resolve an ambiguous result.

On Linux, run the transaction tests from the checkout root:

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service catalog::operations::tests::retire_action
```

With `FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` pointing to trusted local
binaries, the disposable three-voter fixture exercises the command through
two serving routers and verifies CAS bytes on all three owners.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact \
  retire_action::quorum_retire_action_checks_exact_revision_and_preserves_cas
```
