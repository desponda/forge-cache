# Shared-catalog capacity

Run `quorum-summary CONFIG` for a human-readable inspection or
`quorum-capacity CONFIG` for the JSON report. Both use the same
revision-fenced observation. Run them on the trusted loopback deployment
host with the original bootstrap file and a reachable pinned voter majority.
They probe standard storage owners directly, whether the router is running
or stopped. Each owner must serve the capacity RPC with
`FORGE_PREFILL_SOURCE=1`. Use a clean operator shell with the enrolled
`FORGE_MIRROR_ACKS` value, either 2 or 3 (default).

```sh
FORGE_MIRROR_ACKS="$ACKS" timeout -k 5s 30s forge-service quorum-summary "$CONFIG"
```

```sh
FORGE_MIRROR_ACKS="$ACKS" timeout -k 5s 30s "$FORGE" quorum-capacity "$CONFIG" \
  >capacity.json 2>capacity.stderr
```

| Exit | Summary | Capacity JSON | Interpretation |
| --- | --- | --- | --- |
| 0 | `Capacity observation: complete` | One object with `complete: true` | All expected owners returned usable quota and filesystem samples. A known limit can still be exhausted. |
| 1 | `Capacity observation: incomplete` | One object with `complete: false` | An owner is fenced, unreachable, or missing a usable capacity sample. Read stdout for the observations that succeeded and stderr for the diagnostic. |
| 1 | Empty | Empty | Configuration, metadata, placement validation, a changed CONFIG revision or the observation deadline prevented a report. Read stderr. |

The schema is `forge-quorum-capacity-v1`. The command reads the initial
placement, probes each ordered owner once, then reads live catalog quotas
and any repair count in one linearizable transaction. A change to the CONFIG
modification revision discards the entire observation. Ordinary catalog
writes can continue while owner samples are collected. Both quota and
filesystem samples can become stale immediately.

One owner probe round covers up to 24 owners on a shared two-second deadline.
The 20-second asynchronous deadline covers catalog access, owner probes
and the final fence. The external timeout also covers synchronous bootstrap
file access and blocked report output, subject to kernel I/O behavior.
Keep only one observation in flight per catalog.

## Read the summary

| Label | Meaning |
| --- | --- |
| `Quorum:` | Shows state (`active`, `copying`, or `rebuilding`), `generation`, `CONFIG revision` and `required ACKs`. |
| `Rebuilding owner:` | During a rebuild, shows the zero-based group, the flattened zero-based slot and the selected owner's port. |
| `Catalog headroom:` | Remaining `receipts`, `actions` and `action B` from catalog accounting. |
| `Pending repairs:` | In two-ACK mode, shows pending tickets against the limit and `admission enabled` or `admission paused`. |
| `Replacement history:` | In two-ACK mode, shows used and remaining replacement slots across the catalog. Three-ACK mode shows `Pending repairs and replacement slots: disabled in three-ACK mode`. |
| `Group N (active)` or `Group N (prepared destination)` | Shows the zero-based group, weight and bucket count. |
| `Group quota minima:` | Smallest remaining byte, object and part quota in the group. `unknown` means at least one sample failed or was write-fenced. |
| `Group filesystem minima:` | Smallest sampled available bytes for the payload and index paths, separately. `Group filesystem samples: incomplete` means a required sample is missing or unusable. |
| `Port PORT:` | Shows each ordered owner's probe status and any known headroom. A failed probe reports `capacity unknown`. A valid sample reports `pinned sample` and can still show `payload write-fenced` or an `unknown` filesystem reading. |
| `Next:` | A suggested operator action based on the observation. |

Failed port statuses are `identity mismatch`, `transport error`,
`probe timeout`, `owner busy`, `capacity probe unsupported`,
`invalid capacity reply`, and `capacity RPC error`.

A measured zero is pressure on the named resource. For example,
`0 action B` under `Catalog headroom:` means the action-byte quota is exhausted,
even if there are action rows left and the command exits 0. An incomplete
probe means group headroom cannot be established from that observation.
Inspect the affected port and use `quorum-capacity` to see the detailed
status and accounting. Report completeness does not guarantee space for
a write or establish that the router is ready.

## Find the limiting resource

- `catalog` reports `receipts`, `actions`, `action_bytes` and `repairs` as
  exact decimal strings for `used`, `limit`, and `remaining`. A zero
  remainder identifies an exhausted dimension. The limits are 65,536
  published CAS receipts, 16,384 live action rows, 64 MiB of encoded action
  values and 4,096 outstanding repair tickets. The implicit empty object
  has no receipt charge. The repair quota is `null` in strict mode.
  `repair_admission` is false during a prepared expansion even on a catalog
  enrolled for two acknowledgements. Compare action rows and bytes
  separately, since an action overwrite can use more bytes without a new row.
- `groups` describes the active placement at `generation` and CONFIG
  `revision`. A `rebuilding` placement has a newly selected physical owner
  and a pending [rebuild](QUORUM_REPLACE.md). Each active owner entry
  reports the catalog's `expected_member`, even on probe failure. The
  top-level `replacement_history` counts used, limit and remaining changes
  across all groups in a two-ack catalog. It is null in a three-ack catalog.
  During `copying`, `destination` is the prepared group and its
  proposed weight and bucket count. It is `null` during `active` and
  `rebuilding`. Inspect
  both active and prepared groups for writes that must cross the bridge.
- For each group, `quota_headroom` is the minimum remaining byte, object
  and part quota across the three owners. It is `null` if any probe failed
  or any owner returned a write fence. The per-owner rows preserve each
  limit, charge, tail reservation, writability flag and probe status.
  An unavailable or invalid reply has `capacity: null`.
- `filesystem_available_bytes` gives the minimum sampled available
  bytes for the payload path and index path across a writable triple.
  It is `null` if either sample is missing on any owner or if any owner is
  fenced or failed its probe. Inspect the per-owner fields to find the
  limiting path. These paths and different owners can share a filesystem.
  Keep their free-space observations separate. Allow for space reserves,
  index growth and the write's actual chunk and metadata charges.

The live catalog accounting excludes etcd MVCC history, database overhead
and the voter filesystems. Monitor those directly. Owner quotas and file
samples include retained payload on those owners, including copies left
behind by previous placements. The command does not attribute physical
bytes to old generations or estimate reclaimable space. It samples capacity
and identity without validating replica contents or reserving future writes.
See [owner quota and disk accounting](CAPACITY.md#committed-local-cluster),
[quorum health](QUORUM_HEALTH.md), and the [interrupted expansion
procedure](QUORUM_GROWTH.md#recover-an-interrupted-append).

## Choose a supported next step

Match the next step to the exhausted dimension. Catalog limits stay fixed as you add owners.

- For standard receipt slots, an active two-ack catalog with turnover
  enabled and no mark can run `quorum-turnover plan CONFIG 16`. Review eligible rows,
  references and repair exclusions, then use the exact-revision
  [turnover procedure](QUORUM_TURNOVER.md) only for deliberately disposable
  objects. The plan is read-only and receipt retirement leaves owner
  bytes intact. If turnover's prerequisites fail, stop.
- For shared-large receipt slots, [protected withdrawal](LARGE_RECEIPT_PRESSURE.md)
  covers a two-ack catalog after an explicit one-way upgrade. Each cohort
  waits at least 60 seconds before a full action scan. It returns receipt
  quota only. When a dedicated large owner is also short on space, the
  [large owner sweep](LARGE_VOLUME_REUSE.md) requires stopping that owner.
  A successful interior refill may leave filesystem allocation unchanged.
- For action rows or bytes in a **standard catalog**, page
  `quorum-inventory CONFIG actions 64 -` and follow each `next_cursor` until
  the row is visible. [Retire only a known-obsolete action](QUORUM_ACTION_RETIRE.md)
  by its exact row revision.
- For action rows or bytes in an **active two-ack shared-large catalog**,
  use the [action pressure worker](LARGE_ACTION_PRESSURE.md) with a single
  operator. It samples rows by key and can retire a popular result. Both
  action procedures preserve CAS receipts, repair tickets and owner files.
- For repair tickets, reduce incoming writes, restore the pinned owner or
  voter majority, and let a matching router drain verified repairs. Never
  clear tickets or reset the counter. Growth requires zero repair debt.
- For an owner quota or full filesystem, pause or reduce writes and inspect
  the limiting owner. A standard append can add prospective capacity, but
  leaves existing bytes in place. See [online growth](QUORUM_GROWTH.md).
  The narrow [sweep](QUORUM_TURNOVER.md#optional-sweep-of-one-stopped-owner)
  applies only to exact retired receipts on one stopped, pin-checked owner.

Stop on incomplete samples, an unknown or write-fenced owner, pin mismatch,
`copying`/`rebuilding` state or an ambiguous mutation. Preserve stores and
repair tickets. Follow the matching recovery procedure before retrying. A
refused publish can leave owner bytes without a catalog receipt. Confirm
visibility through a router.

## Verification

Run the report fixtures on Linux using the locked dependencies.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  'catalog::capacity::'
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test catalog_presence \
  capacity_smoke::quorum_capacity_reports_live_limits_and_a_stopped_owner -- --exact
```
