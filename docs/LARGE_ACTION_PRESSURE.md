# Retire one action under shared-large pressure

`quorum-action-pressure` is an opt-in tool for an **active shared-large
catalog enrolled with two acknowledgements**. It addresses only the catalog
quotas for action rows and encoded action bytes. It does not reclaim CAS
receipts, payload files, owner disk space, or repair tickets. See [capacity
next steps](QUORUM_CAPACITY.md#choose-a-supported-next-step) for those.
It changes no defaults or generic retirement, turnover, or sweep commands.
Run the [two Linux acceptance checks](VERIFICATION.md#shared-large-action-pressure)
before evaluating the worker with your own traffic.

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
**before** retirement. The worker considers up to 16 rows in key order
and chooses the oldest modification revision, breaking ties by key. That
revision measures when the action was written. A popular action can be
retired. Reads never write recency information.

An idle tick stops after checking sealed usage. Before choosing an action,
each sample checks the full row count against that usage. The worker reads
at most one action record per request. It stops at 4 MiB of sealed values
with at most one record of overshoot. A rotating scan may need one extra
row to check the count and one empty suffix probe at wrap. The first row
counts against the byte budget even when outside the candidate window.

The trigger is 90% or more of either the 16,384-row or 64 MiB action-byte
limit. Review the candidate identity and charge. A preview reserves
nothing. A subsequent command makes its own decision at a fresh cut.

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
router request path or run overlapping watchers. It waits a second between
ticks and retires at most one action per tick. Once triggered, draining
stops when **both** usage dimensions reach 80% or less. The process keeps
polling until stopped. A restart forgets the drain and waits for 90% again.

Only `watch` remembers where its last sample ended. It advances past the
last examined key, even when another writer wins the compare. It wraps to
the beginning after reaching the end. This prevents a hot, frequently
republished prefix from monopolizing every sample. The cursor never
authorizes a deletion. Each attempt requires the same placement, usage
revision and action revision it observed on that tick.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-action-pressure watch "$CONFIG" "$GENERATION" "$PLACEMENT_REVISION"
```

An `idle` line records no mutation. A preview can return `candidate`.
A `retired` line confirms the deletion. A `conflict` means the compare
failed without a change by this attempt. On conflict, `once` exits with
an error and `watch` samples again on a later tick. A timeout, transport
error or changed placement ends the worker. If output is interrupted,
the last attempt might already have committed. Inspect fresh inventory
before deciding what to do next.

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
preview with the pre-retirement line. Expect the row count to fall by one
and `action_bytes` by the candidate's `charged_bytes`. With concurrent
publications, preserve the usage and placement revisions. The difference
in totals can include other writers.

A later lookup can miss until the action is republished, so the build may
have to run it again. A client holding the earlier result can still request
its files. This operation leaves their receipts and owner data in place.
