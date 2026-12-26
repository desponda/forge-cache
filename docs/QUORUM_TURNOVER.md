# Retire unreferenced quorum receipts

Use turnover on a disposable [Linux loopback team cache](TEAM_CACHE.md)
with a dedicated two-ACK catalog and pinned standard CAS owners.
Retire 1–16 exact receipts to release catalog slots and make those
blobs miss through the routers. Sweep orphaned manifests separately.

## Before enabling

Finish or abort any prepared append and complete any member rebuild.
Require `active` status, `acks` equal to 2, the expected generation and
ordered ports. For this rehearsal require healthy voter and owner pins,
complete capacity samples, owner headroom and zero repair debt. Mark and
retire refuse tickets for selected receipts and retain unrelated tickets.

For an existing installation, pause clients and drain outstanding
requests on every router, including already upgraded processes. Wait
for clients with earlier hits to finish their downloads. Stop all older
Forge roles and maintenance processes, including both pool workers and
extra routers. Exclude their restart. Reopen the same catalog and
stores with tools that support the selected CONFIG format. Keep the
bootstrap file. Choose v3 for the
existing manual turnover workflow or v4 for protected withdrawal.
Upgrade every route reader before activating either format. Protected
withdrawal is a one-way format change to `forge-catalog-routes-v4`.
Cancellation preserves the selected format. Keep the voters and
compatible routers running throughout turnover. Resume clients after
confirming activation. Later marks and retirements run online.

## Seed and record a baseline

Use a fresh test installation following [Start from source](TEAM_CACHE.md#start-from-source).
Use ports 19101–19103 for owners and 19000 for the pool. In a clean
operator shell, build the probe from the matching checkout. Set `COUNT`
to 1 through 16. The probe writes 128 KiB CAS blobs without ActionResults.
The first object is the retained control.

```bash
CARGO_BUILD_JOBS=1 cargo build --locked --offline \
  --manifest-path native/service/Cargo.toml --example guest-load
probe=native/service/target/debug/examples/guest-load
service=$HOME/.local/bin/forge-service
CONFIG=$HOME/.local/state/forge-team-cache/quorum.conf
export FORGE_MIRROR_ACKS=2
COUNT=1
"$probe" seed 19000 0 1
"$probe" verify 19000 0 1
"$service" quorum-inventory "$CONFIG" receipts 64 -
"$probe" seed 19000 1 "$COUNT"
"$probe" verify 19000 1 "$COUNT"
"$service" quorum-inventory "$CONFIG" receipts 64 -
"$service" quorum-inventory "$CONFIG" actions 16 -
"$service" quorum-status "$CONFIG"
"$service" quorum-capacity "$CONFIG"
```

Require one receipt followed by exactly `COUNT` new rows, no actions
and null continuation cursors. Save the reports. Pause other operators,
topology changes and writes through the final quota check. Follow
the drain procedure above during activation. Allow concurrent reads
during subsequent turnover.

## Enable and select a batch

Take `GENERATION` and `REVISION` from `quorum-status` fields
`generation` and `revision`. Refresh the CONFIG revision before each
mutation even when the generation stays the same.

```bash
"$service" quorum-turnover enable "$CONFIG" "$GENERATION" "$REVISION"
"$service" quorum-status "$CONFIG"
```

Require `enabled`, `receipt_serial` equal to 1 and an empty
`marked_receipts` for a fresh v3 activation.

For protected withdrawal, run `protect` in place of `enable` on the
fresh route, or use it to upgrade an active, unmarked v3 route. Pass
the exact current generation and CONFIG modification revision.

```bash
"$service" quorum-turnover protect "$CONFIG" "$GENERATION" "$REVISION"
"$service" quorum-status "$CONFIG"
```

Require `protected grace_seconds=60` on activation. Status reports
`retirement_grace_seconds: 60` only in v4. Check that the generation
stayed fixed, the CONFIG revision increased, the receipt serial
advanced once and the mark is empty. If the activation response is
lost, inspect status before issuing another command. This operation
requires a standard two-ACK catalog.

With either turnover mode active and the mark empty, optionally ask
for candidates with a decimal limit of 1 through 16.

```bash
"$service" quorum-turnover candidates "$CONFIG" 16
```

The read-only `forge-quorum-turnover-candidates-v1` report returns
zero or more `entries` up to the limit, in catalog key order. Entries
give lowercase `sha256`, exact decimal strings `size` and
`created_revision`, a zero-based `group` and its ordered `ports`.
Copy the row strings verbatim. For mark, take `GENERATION` from
`generation` and `REVISION` from `placement_revision`. The separate
`revision` field is the observed catalog cut.

### Plan a batch

Before choosing rows, inspect catalog pressure and per-group eligibility
at one cut:

```bash
"$service" quorum-turnover plan "$CONFIG" 16
```

Use a canonical decimal `LIMIT` from 1 through 16. This read-only command
requires an active two-ACK placement, enabled turnover and no mark. It keeps
the existing candidate report fields and entries in canonical order, changing
the schema to `forge-quorum-turnover-plan-v1` and adding `pressure`. It uses
the candidate scan guards and five-minute deadline. The plan is not a
reservation; refresh status and plan before a later mark.

`pressure.referenced`, `repair_excluded`,
`referenced_and_repair_excluded`, `eligible_rows` and
`eligible_distinct_digests` are JSON integer counts of receipt rows, except
that the last counts distinct digest values. Referenced rows include all
authenticated action-closure dependencies. `eligible_logical_bytes` is a
decimal string summing the exact size of every eligible row. A row excluded
by both a reference and a repair ticket is counted once in each exclusion
and once in the overlap. `eligible_rows` is `receipts - referenced -
repair_excluded + referenced_and_repair_excluded`. Different sizes for one
digest remain separate receipt rows and contribute their own exact bytes.
Each `pressure.by_group` entry
has `group`, `ports`, `receipts`,
`referenced`, `repair_excluded`, `referenced_and_repair_excluded`,
`eligible_rows` and `eligible_logical_bytes`, in active group order with the
exact ordered ports. Group counts are JSON integers and
`eligible_logical_bytes` is a decimal string. `pressure.action_rows` and
`pressure.action_bytes` equal reconciled `USAGE`, as an integer and a decimal
string respectively.

Both reports check every receipt, repair ticket and action dependency
at one cut. They hold one page at a time, up to 65,536 receipt records
and at most eight group summaries. A limit of 1 only shortens the preview.
The plan reuses the same walk without storing action values or changing
the catalog. Selection has a five-minute deadline.

The receipt walk requests at most 512 rows or 96 KiB of wire data per
page. It uses one range through 4,096 receipts and 16 disjoint ranges
above that. Even a concentrated catalog at the 65,536-row limit fits
in at most 143 full or final receipt pages. Every range is checked,
including empty ones. Repair tickets and actions have separate page limits.

Use [capacity](QUORUM_CAPACITY.md) to check owner headroom separately.
Retiring an eligible row releases a catalog slot. Its bytes can still
occupy every owner, share chunks with other objects or remain in voter
history. The plan estimates neither disk space nor an eviction order.
Later writes can change eligibility at the same placement revision.
Mark checks current receipts and tickets. Retire proves absence of action
references under the durable mark.

Selection and retirement make separate passes. Both visit the full key
range at a pinned revision, even for a catalog reported as empty. The
sealed `USAGE.action_bytes` at that cut selects the internal action-page
size and range layout. This is the global charged payload-byte sum at
the cut. At or below 4 MiB, pages request up to 64 rows. There is one
contiguous key range for up to 4,096 actions, or 16 contiguous ranges
for 4,097 through 16,384 actions. Above 4 MiB, the legacy eight-row
page and count-based range estimator remain in effect. Use one range through
255 actions, 16 ranges for 256 through 4,096, and 256 ranges above that.
Every range is visited, including empty ranges. Each pass still reads
every action value and reconciles both action count and charged bytes
against the pinned usage record. The 8 MiB plus 32 KiB wire-response
bound is unchanged. With one compact range, at most 4,096 actions require
64 pages. Across 16 compact ranges, a skewed distribution can require up
to 271 pages at the 16,384-action limit. See the [measured scan](VERIFICATION.md#bounded-action-scan).
Budget extra memory for decoded rows, the current
action and the receipt table. Public inventory cursors and the 512-row
candidate-receipt cap are unchanged.

## Mark, then retire or cancel

For the rehearsal select the exact new rows from a fresh receipt
inventory and omit the retained control, even if the candidates report
includes it. From inventory use each row's `sha256`, `size` and
`mod_revision` as `HASH`, `SIZE` and `CREATED`. Immutable receipts
have equal modification and creation revisions. A candidates entry
supplies those same values directly as `sha256`, `size` and
`created_revision`. Check fresh status before marking. If its
revision differs from the selected report's `placement_revision`,
refresh the selection. Supply one to 16 triples with distinct digests
and positive byte sizes of at most 16 MiB.

```bash
"$service" quorum-turnover mark "$CONFIG" "$GENERATION" "$REVISION" "$HASH" "$SIZE" "$CREATED"
"$service" quorum-status "$CONFIG"
"$probe" verify 19000 1 "$COUNT"
```

Require `marked=N` and exact `marked_receipts`. In either mode, the
durable mark keeps CAS reads available and blocks uploads and new
action publications involving those blobs. Append and replacement
also wait for the mark to clear. A lifecycle change can abort
in-flight requests. A refused upload may leave bytes without a
receipt.

In v4, `GetActionResult` returns `NOT_FOUND` when any verified
dependency is marked, including a dependency reached through a
Tree. The router checks the exact CONFIG revision again after
checking owner bytes, which fences a lookup whose proofs cross a
mark. In v3, the mark leaves existing ActionCache lookups visible
subject to their usual dependency checks.

Read `GENERATION` and `REVISION` again. Choose one command at the
**marked** CONFIG revision. To leave the receipts live, run `cancel`
and require `cancelled`. Verify the selected receipts are unchanged.
To withdraw the marked batch, run `retire`.

```bash
"$service" quorum-turnover cancel "$CONFIG" "$GENERATION" "$REVISION"
```

```bash
"$service" quorum-turnover retire "$CONFIG" "$GENERATION" "$REVISION"
```

In v4, `retire` first verifies the exact generation, CONFIG revision,
marked receipts and absence of their repair tickets. It then waits a
full 60 seconds on the command process's monotonic clock and
rechecks that exact cohort before scanning. Every invocation starts
its own full wait. If the command is interrupted, reread status
before restarting it. The interval starts at the command's
validated admission of the batch. A client may retain a
previously returned ActionResult or defer its downloads beyond
the interval.

Both modes scan sealed action dependency closures at one catalog
cut, with a five-minute scan timeout. It checks
the action count and charged bytes, and any reference to a marked
digest and size refuses the whole batch. The enduring mark fences
new references during the scan. The final transaction compares CONFIG,
every selected receipt revision, absence of selected repair tickets and
the usage revision. It deletes the entire batch, debits receipt count
and clears the mark atomically. Stored ActionResults remain untouched.

After `retired=N`, require unchanged generation and pins, a higher
revision and serial, an empty mark and all selected rows absent. In
this rehearsal `catalog.receipts.used` falls by `N`, `remaining` rises
by `N` and action quota stays unchanged. Verify the control below.
Separately verify each retired fixture ID through the pool and require
gRPC `NOT_FOUND`. An already admitted read can still complete.

```bash
"$service" quorum-status "$CONFIG"
"$service" quorum-inventory "$CONFIG" receipts 64 -
"$service" quorum-capacity "$CONFIG"
"$probe" verify 19000 0 1
```

A dependency refusal leaves the mark and receipts in place. Cancel
to retain the action, or [retire the disposable action](QUORUM_ACTION_RETIRE.md)
and recheck the mark. Compaction, corruption and timeout fail the scan.
Investigate or cancel at the current revision. After a lost response,
reread status and inventory before retrying. An empty mark and absent
rows can indicate committed retirement. Confirm the saved identities
and accounting. A new receipt incarnation requires a new decision.

## Optional sweep of one stopped owner

Retirement leaves owner bytes intact. After confirming it, take the
recorded digest and size pairs and confirm the selected owner's pin in
capacity. Sweep requires enabled turnover and an empty mark. Keep both
survivors, the voters and the pool online. This example stops the first
owner of the initial triple.

```bash
PORT=19101
DIRECTORY=$HOME/.local/state/forge-team-cache/owner-1
systemctl --user stop forge-team-owner@1.service
systemctl --user show forge-team-owner@1.service --property=ActiveState,MainPID,ControlPID,Result --all
ss -H -ltn "sport = :$PORT"
"$service" quorum-status "$CONFIG"
```

Require `ActiveState=inactive`, both PIDs zero, `Result=success` and
no listener. Run the sweep with the generation and CONFIG revision
from that status report. Supply one to 16 exact pairs. The command opens the
owner exclusively, verifies the current pin and audits the dedicated
CAS store. The two surviving peers must pass identity probes. The
operator checks for absent receipts and repair tickets before and after
advancing CONFIG. A pre-sweep upload cannot publish with its old epoch
and owner acknowledgements. A new upload accepted by the two live peers
after the absence check must record repair debt for the stopped owner.

```bash
"$service" quorum-sweep "$CONFIG" "$GENERATION" "$REVISION" "$PORT" "$DIRECTORY" "$HASH" "$SIZE"
```

An unexpected pin, conflicting local size, still-published receipt or
repair ticket refuses the sweep. A failure can follow a CONFIG advance
or committed local removals. Keep the owner stopped and recheck
status and inventory. Once the cause is resolved, retry at the fresh
revision if the same pins and unpublished pairs still match. The
retry skips already absent manifests. If a receipt has returned,
preserve its copies and let repair restore redundancy. Success reports
`removed=N trimmed_bytes=B`.

```bash
systemctl --user start forge-team-owner@1.service
"$service" quorum-capacity "$CONFIG"
"$probe" verify 19000 0 1
"$probe" verify 19101 0 1
```

Wait for current unit readiness, the original pin, complete capacity
and drained repair debt before touching another owner. Verify direct
presence of the retained bytes and absence of swept fixture bytes on
that owner. The untouched owners can still hold the retired blobs.
A later routed reupload publishes a new receipt only after the normal
owner acknowledgements. Check its newer row revision and exact copies.

`removed` counts local manifests. Shared chunks stay live until their
last local reference goes away. `trimmed_bytes` counts audited segment
suffix bytes removed, and it can be zero. Interior holes can stay
allocated and may be eligible for [gap reuse](QUORUM_RECLAIM.md#use-interior-space)
on a compatible owner. Compare the [owner quota, segment and filesystem
samples](QUORUM_CAPACITY.md) independently. Receipt quota relief gives
no estimate of etcd file shrinkage, filesystem space or owner write
headroom. Sweep audits the local store, so its cost includes the
retained data on the selected owner as well as the bounded selection.

## Verification

Set `FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` to absolute paths of
the local 3.7.5 tools. Run the disposable Linux fixtures from the
checkout root. They exercise a durable mark surviving reopen, refused
retirement of a mixed batch with an action dependency, a fenced owner
sweep and deliberate republication. Run the [pressure, reuse and
interruption checks](VERIFICATION.md#receipt-pressure-and-owner-reuse)
to verify the plan at full capacity and confirm that fresh publication
can finish while a stopped owner's sweep holds the volume lock.

For the protected variant of the rehearsal, use `protect` during
activation. Check the status field and exact mark, mark a disposable
action's dependency and require the action lookup to miss while a
direct CAS read through the router still succeeds. Retirement must
refuse the referenced batch. Retire the disposable action or cancel
the mark before further maintenance. For a clean, unreferenced batch,
start a protected retirement, interrupt it during the wait and inspect
the retained receipts before rerunning at the exact marked revision.
Allow the full wait plus the existing scan budget.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact turnover::turnover_recovers_a_committed_mark_and_republishes_only_after_owner_acks
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact referenced::referenced_tree_receipt_retirement_refuses_whole_mixed_batch
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact retired_disk::sweep_refusals_preserve_bytes_and_retired_digest_can_be_republished
```
