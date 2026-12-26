# Shared-catalog capacity

Run `forge-service quorum-capacity CONFIG` on the trusted loopback deployment host with the
original bootstrap file. A pinned voter majority must be available. The
probe connects directly to standard storage owners, so the router can be
serving or stopped. Each owner must already serve the capacity RPC, enabled
with `FORGE_PREFILL_SOURCE=1`. Run the operator command in a clean shell
with the enrolled `FORGE_MIRROR_ACKS` value, either 2 or 3 (default).

```sh
FORGE_MIRROR_ACKS="$ACKS" timeout -k 5s 30s "$FORGE" quorum-capacity "$CONFIG" \
  >capacity.json 2>capacity.stderr
```

| Exit | Standard output | Interpretation |
| --- | --- | --- |
| 0 | One JSON object | All expected owners returned usable quota and filesystem samples. A known limit can still be exhausted. |
| 1 | One JSON object | One or more owners are fenced, unreachable, or missing a usable capacity sample. Other observations remain available. |
| 1 | Empty | Invalid configuration, unavailable metadata, an invalid placement or a placement change, or the observation deadline prevented a report. See stderr. |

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
  proposed weight and bucket count. It is `null` during `active`. Inspect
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

## Verification

Run the report fixtures on Linux using the locked dependencies.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  'catalog::capacity::tests::'
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test catalog_presence \
  capacity_smoke::quorum_capacity_reports_live_limits_and_a_stopped_owner -- --exact
```
