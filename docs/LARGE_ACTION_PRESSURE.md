# Retire one action under shared-large pressure

`quorum-action-pressure` is an opt-in tool for an **active shared-large
catalog enrolled with two acknowledgements**. It addresses only the catalog
quotas for action rows and encoded action bytes. It does not reclaim CAS
receipts, payload files, owner disk space, or repair tickets. See [capacity
next steps](QUORUM_CAPACITY.md#choose-a-supported-next-step) for those.
It changes no defaults or generic retirement, turnover, or sweep commands.
Use with the matching implementation and acceptance checks; results are pending.

## Check the active cut

Use the original bootstrap and policy from the [large-team setup](LARGE_TEAM.md),
with `FORGE_MIRROR_ACKS=2` on every operator command. Confirm active status
and copy its generation and CONFIG revision. Stop if status is unavailable,
the catalog is copying or rebuilding, or voter majority is missing.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-status "$CONFIG"
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-action-pressure preview "$CONFIG" "$GENERATION" "$PLACEMENT_REVISION"
```

`preview` is read-only. Each tick emits one compact JSON line with schema
`forge-action-pressure-v1`, mode, decision, generation, placement/usage
revisions, `actions`, `action_bytes`, `sampled`, and a nullable candidate
(SHA-256, size, row `mod_revision`, `charged_bytes`). Counts are from the cut
**before** retirement. The bounded scan examines at most 16 active rows and
4 MiB plus one value; it selects the lowest `mod_revision`, then key, within
those rows. This is not a global oldest-row guarantee.

The trigger is 90% or more of either the 16,384-row or 64 MiB action-byte
limit. `preview` never writes. Review candidate identity and charged bytes;
referenced file receipts are not thereby unused or reclaimable.

## Choose one-shot or supervised draining

For one explicit deletion, use `once`. It can retire at most one action and
only while pressure meets the trigger. It does not retry a lost or ambiguous
mutation internally.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-action-pressure once "$CONFIG" "$GENERATION" "$PLACEMENT_REVISION"
```

For controlled repeated reclamation, run one `watch` process under a separate
operator-managed supervisor, with its JSON lines captured. Do not put it in a
router request path or run overlapping watchers. A tick is no faster than one
per second; it retires at most one action per tick and exits after **both**
action usage dimensions are at or below 80% of their limits.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-action-pressure watch "$CONFIG" "$GENERATION" "$PLACEMENT_REVISION"
```

Each `watch` line reports pre-retirement counts. `idle` means no action was
deleted in that tick; `candidate` identifies a proposed row; `retired`
records a completed deletion; `conflict` means a fence or concurrent change
prevented the operation. Stop on `conflict`, command failure, or uncertain
completion. Do not rerun `once` blindly. Recheck status, then make a fresh
preview at the current generation and CONFIG revision.

## Verify the outcome

After a confirmed `retired` decision, run a fresh `preview` for the same
active placement and read a fresh action inventory cut:

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-action-pressure preview "$CONFIG" "$GENERATION" "$PLACEMENT_REVISION"
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-inventory "$CONFIG" actions 64 -
```

Follow `next_cursor` until the old `(sha256, size, mod_revision)` is absent.
If the same action appears with a newer `mod_revision`, treat it as a new
row and stop for a fresh decision. In a quiescent catalog, compare the new
preview with the pre-retirement line: action count should fall by one and
`action_bytes` by the candidate's `charged_bytes`. Concurrent publications
can change those totals; preserve the usage and placement revisions and do
not claim the difference as this deletion alone.

Deleting an action makes future lookups miss until it is published again; a
build may have to execute locally. Its CAS receipts and owner data remain.
This is not a disk-pressure remedy, receipt cleanup mechanism, or promise
that output bytes can be reclaimed.
