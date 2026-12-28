# Shared metadata with three voters

A team cache has multiple routers that can publish a build result.
The routers use etcd to agree on placement rules, upload receipts,
action results and outstanding repairs. The `quorum-*` commands manage this shared catalog.
Two of the three etcd processes must be available for the catalog to make
progress. That majority is the quorum.

File replication is a separate decision. A catalog can require all three
storage owners to acknowledge a write or allow two acknowledgements with
a durable record of the missing copy. A read needs a verified copy.
[Compare restart behavior and local setups](CHOOSE_A_CACHE.md#do-i-need-etcd).

Two or more router processes can use one pinned bootstrap configuration to serve the
same immutable CAS receipts and mutable action results. A router can be
restarted with the original bootstrap file, including after a committed append.
This opt-in profile tests router and metadata recovery and online placement
appends in an isolated Linux lab. The normal build connects to loopback services only. Do not
expose the experimental catalog or issue writes directly to its members.

For the three-acknowledgement release target, run the [offline host
preflight](VERIFICATION.md#independent-host-preflight). It checks the proposed
failure domains and shows which routes the current service cannot select.

For a persistent local installation, follow the [team service kit](TEAM_CACHE.md).
The kit configures [a supervised pair of routers](QUORUM_POOL.md) and
bounded RAM per worker. Use the manual instructions below for separately
managed standard routers.

For files above 16 MiB, see the [large team profile](LARGE_TEAM.md).
It requires a fresh catalog, two acknowledgements, one or two dedicated
owner triples and private scratch per router. It supports ByteStream
objects up to 128 MiB and action closures up to 192 MiB. Large action
publication requires three verified copies per dependency by default.
The opt-in [action publication exception for one unavailable owner](LARGE_TEAM.md#opt-in-to-action-publication-with-one-owner-unavailable)
applies only to a narrow active-placement case. Use
[the large-file expansion procedure](QUORUM_GROWTH.md#large-quorum-append)
to add storage. Use [large owner recovery](QUORUM_REPLACE.md#replace-a-large-owner)
for a lost volume. The standard reclaim and sweep paths remain unavailable.
Protected receipt retirement is available only as the explicit v5
shared-large opt-in described in [large receipt pressure](LARGE_RECEIPT_PRESSURE.md).
It releases eligible catalog receipt slots only. The separate
[large owner sweep](LARGE_VOLUME_REUSE.md) can then remove unreferenced
manifests on one stopped owner and enable bounded interior reuse.
Both procedures are opt-in. Standard `quorum-turnover` commands do not
apply to shared-large catalogs. Its optional `FORGE_LOCAL_VERIFY=1` rollout checks file
dependencies on `GetActionResult` at pinned large owners. Start with the
[rollout and scope](LARGE_TEAM.md#verify-action-dependencies-without-changing-data-transfers)
before changing any owner or router. It does not alter streamed CAS
downloads, action publication or repair. The procedures below apply to
standard catalogs and owners.

## Choose one authority

| Requirement | Shared catalog | Local action store |
| --- | --- | --- |
| Concurrent independent action writers | Routers check for conflicting changes in a shared catalog transaction | One publishing authority |
| Restart a router | Start another with the same configuration and route clients to it | Recover the local action volume |
| One metadata voter unavailable | Remaining majority can serve after any election | No external voters |
| One storage owner unavailable | Existing data can be read with a voter majority and a verified copy. New writes default to three copies. An explicitly enrolled two-copy catalog can publish degraded writes during active placement. | [Two-ack recovery](CLUSTER_PRESSURE.md) is available with a durable local repair queue |
| Expand while routers serve | [Add a storage group online](QUORUM_GROWTH.md) with destination-first writes and conditional publication | [Online expansion](LIVE_GROWTH.md) coordinated by the local authority |
| Placement | Start with one, two, four or eight ordered triples. Append one weighted triple at a time up to eight groups. | See [cluster operation](NATIVE_CONFIG.md) |

These profiles have separate catalogs. Keep their storage and configuration
separate and choose one authority for the lifetime of a layout. Use
`quorum-*` with the shared catalog and `grow-live` with the local action
store. The latter uses its own placement, repair debt and recovery
procedures. A client using a single unsupervised router needs a failover
procedure. A pooled endpoint survives an individual worker restart on the
same host. Existing connections to that worker must reconnect.

## Start a disposable cluster

Use a private, dedicated three-voter etcd v3 cluster. The measured version
is 3.7.5. All three voters need persistent, independent directories. Assign
distinct client and peer ports. Start three fresh standard owners with one
private store each. Use a separate working directory for the configuration.
Only initialize against the intended empty catalog, with every peer up.
For a complete self-contained setup use the drill below. Given running
voters on 2379, 2381 and 2383 and owners on 19101 through 19103, the
equivalent Forge commands in separate processes are

```sh
"$FORGE" quorum-init "$CONFIG" 2379,2381,2383 19101,19102,19103
"$FORGE" quorum-router "$CONFIG" 19000
"$FORGE" quorum-router "$CONFIG" 19001
```

Set `FORGE` to the matching service executable and `CONFIG` to a new
regular-file path in an existing private directory. Initialization
requires the same three voting members at every voter endpoint and records
the cluster ID, ordered member IDs and distinct persisted owner identities.
The catalog transaction precedes the local file sync. If the file is missing
after an interrupted initialization, repeat with exactly the same identities
and port order. Preserve any partial file for diagnosis. Never replace an
existing file during enrollment. Verify the catalog against the surviving
configuration before redirecting clients. A new empty owner on the same port
is a different member. Use strict reopen on the owner processes.

Startup verifies the saved configuration and current voting membership.
The printed router address confirms a bound listener. Check owner readiness
with real reads and writes before sending traffic. See the
[configuration reference](NATIVE_CONFIG.md) for general service settings. Use the
`guest-lab` build and its fixed private links only in the isolated
[seven-guest recovery](../test/guest/quorum/GUEST.md) or
[quorum growth](QUORUM_GROWTH.md) lab.

### Enroll a two-copy catalog

Start with a separate fresh lab, an empty dedicated catalog and fresh owner
stores. The bootstrap file and catalog bind the acknowledgement policy at
enrollment. The original three-copy format stays the default. Keep all
routers and operators on binaries that understand the enrolled format.
Every `quorum-*` invocation on a two-copy catalog needs
`FORGE_MIRROR_ACKS=2`, including status, resume and abort. Missing the
setting selects three on a standalone router. A [pool](QUORUM_POOL.md)
requires an explicit choice even for three copies. A three-copy file
refuses `2`. Use a per-process setting so the
supervisor applies it again on restart.

```sh
FORGE_MIRROR_ACKS=2 "$FORGE" quorum-init "$CONFIG" 2379,2381,2383 19101,19102,19103
FORGE_MIRROR_ACKS=2 "$FORGE" quorum-router "$CONFIG" 19000
FORGE_MIRROR_ACKS=2 "$FORGE" quorum-router "$CONFIG" 19001
FORGE_MIRROR_ACKS=2 "$FORGE" quorum-status "$CONFIG"
```

For this fresh enrollment require `acks: 2`, `repairs: 0`, `state: active`
and generation 1 with the expected ordered groups. Use routed reads and
writes to validate the resulting service. Changing the setting on an
existing catalog is unsupported. Preserve the original file and metadata
together. A policy mismatch calls for correcting the process configuration.

## Check owner and client availability

Run [`quorum-health CONFIG`](QUORUM_HEALTH.md) with the enrolled policy
to inspect pinned owner health in the active and prepared placements.
`quorum-status` reports the catalog state and repair count. Use
[quorum capacity](QUORUM_CAPACITY.md) to compare catalog quota headroom
with each pinned standard owner's quotas and filesystem space. Preserve
its JSON on a degraded exit. These probes leave client and payload
verification to the recovery drills.

Use [quorum inventory](QUORUM_INVENTORY.md) to page published receipts
and action closure summaries at a fenced historical revision. Restart a
scan after compaction or a placement change. Reclamation still requires
an independent replica and dependency audit.

The [endpoint drills](../native/service/examples/quorum-drill/ENDPOINT.md)
test one stable client address across a router replacement. The client
opens a new TCP connection to the same address. An interrupted read must
return a terminal error and restart from byte zero. The test relay runs
only in the disposable fixture. The [pool recovery checks](VERIFICATION.md#shared-endpoint-and-storage-recovery)
use the actual listener. Qualify host failover separately.

## Prefer reads near a router

A router can try a nearby healthy copy first. Supply owner identities
from [the capacity report](QUORUM_CAPACITY.md), using the enrolled
`expected_member` value in each selected `groups[].owners[]` entry.
Use your own placement records to decide which owners are nearby.
The service does not discover network distance or availability zones.

Set `FORGE_NEAR_OWNER_IDS` to a comma-separated list of 1–24 distinct
nonzero IDs. Each ID has 64 lowercase hex digits. For example, given
a standard catalog and two selected identities in the current shell,
start one router with the enrolled acknowledgement policy.

```sh
FORGE_MIRROR_ACKS="$ACKS" FORGE_NEAR_OWNER_IDS="$PIN1,$PIN2" \
  "$FORGE" quorum-router "$CONFIG" "$PORT"
```

Give each router its own list. For a `quorum-pool`, the supervisor
passes the list to both workers and to their replacements. The large
profile keeps its [scratch directory](LARGE_TEAM.md#prefer-nearby-owner-reads).

Healthy owners lead. Within a health tier, listed pins lead and equally
preferred owners take turns. Other copies remain available for fallback.
The hint affects read order only. Placement, identity checks, write
acknowledgements and replication remain unchanged. Concentrating reads
can saturate a single owner. Watch [per-peer attempts and selected
items](#loopback-router-metrics) as you roll out the setting.

A replacement at the same address has a new pin. Stale or unknown IDs
have no effect. Update the list and restart that router to change the
preference. Unset the variable and restart to restore ordinary rotation.
Neither operation changes the bootstrap or the catalog.

## Independently committed receipt counters

[Striped initialization](CLI.md#spread-receipt-writes-across-eight-counters)
is an opt-in fresh format for standard owners. It preserves the owner
triples, voting quorum, acknowledgement policy, action limit and total
receipt capacity. A router still checks all eight counters in one
linearizable snapshot. Separate writes conflict only where the
transaction predicates overlap. One hot lane can still be a bottleneck.
Use the [accounting decision](decisions/0036-striped-receipts.md)
for the smaller transaction pages and upgrade boundaries. The original
single-counter page sizes below apply to `quorum-init`.

## Publication and limits

The limits and acknowledgement exceptions below describe the standard
profile. See [large team boundaries](LARGE_TEAM.md#boundaries) for sealed
transfers and recovery on dedicated large owners.

* A nonempty object becomes visible when the router commits a receipt for
  the exact digest and size after all required owner acknowledgements.
  Three copies are required by default. During an active two-copy
  placement, one transient owner failure or a cooldown omission can be
  tolerated when both other owners acknowledge and the catalog commits
  repair debt. A second omission, identity mismatch or storage capacity
  error cannot satisfy this rule. A moving write during prepare requires
  the target triple first, then the entire current triple. The canonical
  empty object is implicit and has no receipt. A direct read on a private
  owner can reveal an uncommitted copy. Routed presence, reads, completion
  queries and action dependencies cannot use it. Receipts alone do not prove current storage
  health. A completion query checks the owners under the current policy.
  Under prepare it also checks the pending triple for a moving receipt
  published during prepare.
* Each preflight reads up to 64 distinct keys per linearizable transaction.
  A large request can observe different committed revisions across pages.
  An existing immutable receipt needs no second catalog read for publication.
  Both write APIs still resend the payload and require owner replies, so
  retrying can restore a missing copy. A duplicate that receives all
  required replies without incurring repair debt can complete if quorum is
  lost after preflight. New receipts and degraded writes require a commit.
* A publication page contains at most 60 new receipts. A fresh snapshot
  checks the quota and current receipts after owner I/O. Snapshot validation
  binds the CONFIG creation revision to the usage namespace. The transaction
  compares the exact CONFIG bytes and modification revision, the usage
  revision and the absence or revision of each key written. Conflicts permit
  up to eight attempts per page. Earlier
  committed pages survive a later conflict. The router rechecks visibility
  on definite contention or quota refusal. A lost mutation response is
  ambiguous. Never infer absence from a timeout. Recheck visibility through
  a healthy router before deciding which immutable data to retry.
* An action publication requires receipts for its referenced CAS objects.
  It verifies each dependency on all active owners by default. On an
  active two-copy placement it may verify two copies when the third is
  transiently unavailable or missing. Any repair tickets required by that
  verification commit before the action update. During prepare, all
  current copies must verify. Moving outputs must also be verified on the
  pending group. A definite missing destination copy can be staged from
  verified source bytes and checked again.
  The action and accounting update commit together under that placement
  fence. Concurrent updates to one key can both succeed in order. Read the
  authoritative result after an ambiguous response. Blind replay could
  overwrite a newer result.
* A routed batch read has 25 ms to acquire slots after unary admission.
  A nonempty routed write with valid items reserves one of three
  [writer slots](decisions/0038-router-write-admission.md) before its
  first owner mutation and holds it through publication. Its shared
  one-second cutoff covers waiting for the writer slot and for any of
  four outbound body slots across groups and fallbacks. A free slot
  can be acquired immediately after the cutoff. A queued call that
  resumes late must give the slot back. Dispatched work keeps its
  existing RPC deadlines.
* Each router has a separate [publication queue](decisions/0029-batch-publication.md).
  Up to 16 batches can wait for pickup for 250 ms. Fully acknowledged
  sets of 1–16 distinct, nonempty objects at the same placement revision
  can share one transaction with up to 60 entries before deduplication.
  A full queue sends a fully acknowledged batch down the direct path.
  A batch that needs repair tickets takes an exclusive turn. It returns
  `RESOURCE_EXHAUSTED` if the queue is full, as does any batch that
  expires before pickup. After pickup the commit can outlive this timer.
  Check individual outcomes and reconcile ambiguous writes before retry.
  This queue does not group ByteStream writes or action updates.
* Writers can still contend across routers. After an initial conflict,
  attempts two through seven include a read of the page, placement and
  usage on a failed compare. The next attempt validates that snapshot
  before computing a new mutation. Eight failed compares return
  `ABORTED`. An ambiguous write reply never authorizes a retry.
* Each catalog client admits four simultaneous metadata transactions and
  up to 16 FIFO waiters for at most 250 ms. Queue overflow and expiration
  return `RESOURCE_EXHAUSTED` before contacting a voter. Queued transactions
  have the existing 1 MiB plus 32 KiB wire limit and a 1 MiB plus 64 KiB
  retained transaction budget, or at most 17 MiB per client's full queue
  excluding allocator overhead and the caller's other RPC state. Waiting
  creates no encoded request or clone. The per-endpoint attempt budget
  remains 1.8 seconds. Read-only requests can try another pinned endpoint
  on unavailability. Mutations receive no automatic transport replay.
  Latency across all pages and attempts can be longer. Loss of a voter
  majority can block routed reads of published data as well as fresh
  writes. The owner copies alone cannot authorize visibility.
* Fixed live limits are 65,536 blob receipts, 16,384 actions, 1 MiB per
  encoded action and 64 MiB of total action payload. Owners keep the
  16 MiB standard object limit and their own byte, object and part quotas.
  Account separately for etcd history, log files, snapshots, indexes and
  physical bytes left by incomplete writes. The operator can
  [retire one action revision](QUORUM_ACTION_RETIRE.md) to recover action
  quota. For two acknowledgements, [v3 turnover](QUORUM_TURNOVER.md)
  can free receipt quota. Continue to budget owner and voter disk space.
* A CAS batch allows up to 4,096 items and a 3 MiB declared payload budget.
  Check each returned item. A ByteStream upload covers one object up to
  16 MiB in at most 16,384 messages. The router verifies the length, digest,
  and clean stream termination before forwarding, and returns the
  committed size only on success. For either API, check the published
  receipt through a healthy router after an ambiguous response.

### Observe and recover the shared repair backlog

For a degraded immutable write, the router commits the receipt, the
repair ticket and any quota or queue count changes in one conditional
transaction per page. Tickets are keyed by digest and size. A degraded
retry renews the ticket revision without charging a second slot. New
tickets compare the active placement, so prepare and degraded publication
cannot both commit against the same prior state. The cap is 4,096 pending
tickets across the catalog. A full queue can return `ResourceExhausted`
after owner writes. A failed batch can leave earlier pages committed.
Check routed visibility and bytes before retrying only the necessary
immutable writes. For an uncertain action update read the current result
before choosing whether to write again.

1. Check `quorum-status` using the enrolled policy. Record `acks`,
   `repairs`, `state`, `generation`, and `revision`. `repairs` is the
   catalog-wide committed ticket count. It can change between samples and
   says nothing about the bytes on any particular owner. If the command
   fails, preserve the error and restore access to a pinned voter majority
   before interpreting the count.
2. If the original volume is lost, a standard active two-copy catalog
   can use the [replacement guide](QUORUM_REPLACE.md). Check the generation
   and remaining slots with [the capacity report](QUORUM_CAPACITY.md). The new pin is
   authoritative from the selection transaction on. For a temporarily
   unavailable owner, restore the same pin on its original volume and port with
   `FORGE_REQUIRE_EXISTING_STORE=1`. Keep a matching two-copy router
   running or start one from the original bootstrap file. Each router
   can pick up outstanding work after restart in pages of up to 64
   tickets. The tickets and counter persist in etcd.
3. Watch the count and router logs while verifying acknowledged data.
   Repair streams a verified source, checks the existing copies, fills
   definite misses and verifies the new copies. Unavailable or corrupt
   peers prevent retirement. Retirement compares the placement and exact
   ticket revision, then removes the ticket and decrements the count
   together. If etcd commits but the response is lost, check
   `quorum-status` to resolve the queue state. Concurrent routers can
   duplicate the verification work.
4. If debt stalls, reduce incoming work and check owner space, identity,
   health and voter connectivity. Background repair defers when it cannot
   reserve capacity while leaving a foreground transfer slot free. At
   sustained load there is no guaranteed drain time. Keep owner volumes,
   catalog records and the bootstrap intact. `repair-status` and `repair`
   operate on the local authority. The shared catalog uses `quorum-status`
   for backlog observation and router-driven repair.

Confirm a return to zero and independently verify the affected objects on
their active owners before relying on restored redundancy. Zero describes
tracked obligations at the sampled revision. Continue checking payloads,
action outputs and space separately. Never clear tickets or reset the
counter to admit writes or force growth.

After a transient owner failure, the worker remembers the failed slot for
that placement group and tries it first on the next attempt. This avoids
streaming healthy copies again while the slot stays unavailable. Only
`Unavailable` and `DeadlineExceeded` can set the hint, with wrong-member
replies excluded. A successful copy check restores the usual slot order.
Every successful pass checks all three pinned members. The retry hints
are bounded by the group limit and reset on router restart.

### Verify files without downloading them

This section describes the standard-catalog rollout. The shared large
catalog has a separate, opt-in `FORGE_LOCAL_VERIFY=1` procedure in the
[large team guide](LARGE_TEAM.md#verify-action-dependencies-without-changing-data-transfers).

By default the router reads and verifies output bytes when checking
an action. For a trusted loopback deployment, a pinned owner can instead
read and verify its own file and return the digest and size. A missing
file, an invalid reply or a failed integrity check cannot establish a
valid dependency. A normal CAS download still transfers verified data.
The router still fetches a Tree to expand its dependencies. Copying a
missing replica during repair still needs the source bytes.

1. Plan for owner read and CPU load. Start every standard owner with
   `FORGE_LOCAL_VERIFY=1`, including pending and replacement owners.
   Preserve the original directory, port and member identity on restart.
   Use `FORGE_REQUIRE_EXISTING_STORE=1` when reopening. Check readiness
   and drain repair work between owner restarts.
2. Restart each `quorum-router` or `quorum-pool` with the same flag and
   the original acknowledgement policy. A pool passes it to both
   workers and to their replacements. Account for the interruption
   when restarting the supervisor. Keep growth workers configured
   [separately](#verify-on-the-destination-owners).
3. Publish and retrieve an action, then download and verify its actual
   output. Check the [paired workload](VERIFY_LOAD.md#shared-catalog)
   against your baseline. Measure the busiest owner and tail latency.
4. To return to streamed checks, unset the flag on routers, supervisors
   and any copy workers first. Confirm all consumers have switched back
   before unsetting it on owners. A peer without verifier support can
   cause action checks to fail. There is no fallback to unchecked hits.

The catalog format, admission rules, repair obligations and RAM budget
are unchanged. This option is off by default. Guest routers and the
installed team helper do not enable it.

### Loopback router metrics

Set `FORGE_INVENTORY_PORT=0` on a serving `quorum-router` to enable
Prometheus counters. Use the loopback address after `inventory=` on the
startup line for `GET /metrics`. The default leaves the listener and
counter bank disabled and prints just the gRPC address. The endpoint uses
the same [HTTP limits and loopback request checks](MIRROR_METRICS.md) as
the local mirror listener. Keep the variable scoped to the serving
process. Commands such as `quorum-status` reject it even at zero. Plan a
port disjoint from current and future owner and voter ports. A later route
that overlaps the local listener will be rejected by that router.

The listener allows four simultaneous connections,
an 8 KiB HTTP buffer, a 16 KiB report and five seconds per connection.
The router serves no inventory APIs on this listener.

A scrape reads process-local counters and the last installed committed
group set without contacting the catalog or owners. Prepared destinations
have no series. A group becomes visible once that router observes the
commit, so two routers can show different group sets during cutover.
Existing counters survive route changes within a process and reset on
restart. Scrapes can still work during voter loss. Use a successful
`quorum-status` for the latest catalog-wide repair count and revision.
Group and peer labels are zero-based positions in the committed layout.

| Labels | `forge_mirror_` counter suffixes |
| --- | --- |
| `group`, `peer` | `read_attempts_total`, `read_selected_items_total`, `deadline_failures_total`, `skipped_calls_total` |
| `group` | `degraded_write_items_total`, `repair_completions_total`, `repair_failures_total`, `repair_transfer_deferrals_total` |

Degraded writes count published items carrying durable repair obligations,
including renewed tickets. A disconnected client may miss the acknowledgement.
Repair completions count only
confirmed exact ticket deletions by that router. A stale or already removed
ticket earns no credit. A retirement call with an error earns no credit,
even if etcd applied a deletion. Failure and deferral counters describe
attempts and transfer admission. They can rise more than once per ticket.
See the [loopback retry fixture](QUORUM_DRILL.md#retry-ordering-and-metrics-fixtures)
for the measured source read budget.

## Recover space after a committed append

The [reclaim procedure](QUORUM_RECLAIM.md) verifies the new copies and
removes historical manifests from one stopped source. The catalog and
routers stay online. It preserves published receipts, so this helps
owner quotas only. A full catalog still refuses new receipts.

To recover catalog slots, follow the separate [turnover procedure](QUORUM_TURNOVER.md).
It requires upgrading all roles before activating v3. The operator
selects up to 16 exact unreferenced receipts, fences concurrent publication,
checks for live dependencies and withdraws the cohort in one transaction.
A stopped owner sweep is optional. Keep the original membership bootstrap
and use a v3-capable binary on every subsequent start.

## Placement during online growth

Keep the bootstrap file unchanged. It pins the catalog cluster and its three
voters and records the original owner identities. The catalog
`/forge/v1/config` row holds the active placement, its modification revision
and any pending placement. A warm router reads requested catalog rows under
a conditional check of its cached CONFIG revision. A failed check triggers
a linearizable reload and validates the successor against the original
configuration and the router's known history.

| Catalog state | Routing and publication |
| --- | --- |
| Original generation active | Reads and writes use the original placement and the enrolled acknowledgement policy. |
| Append prepared (`copying`) | In a two-copy catalog, prepare requires zero repairs and pauses degraded publication. Reads use the current generation. Stationary writes require its entire triple. Moving writes require the pending triple first, then the current triple. A completion query for a receipt predating prepare verifies the current triple. A moving receipt created during prepare requires both triples. |
| Successor active | The new generation serves the committed placement under the enrolled policy. Historical source bytes may remain on disk. |
| Append aborted | The prior generation stays active under the enrolled policy. The CONFIG revision and the abort count advance. The worker's old claim can no longer authorize cutover. Destination bytes already written may remain on disk. |

In a two-copy catalog, a typed socket connection refusal or reset from a
pending destination can trigger an abort during a moving CAS or ByteStream
write. The router can continue on the original placement after observing
the exact aborted revision. Overlapping uploads on the same router can
share that outcome only while a fresh catalog read still confirms the
same rollback. A source-owner failure, gRPC refusal, timeout,
integrity or identity error, or quota or admission refusal does not
authorize this automatic abort. If activation or a newer prepare wins the
race, confirm the current route before retrying unpublished objects.
[Foreground write behavior and recovery](QUORUM_GROWTH.md#foreground-writes-during-owner-loss)

When a definite route change invalidates a new receipt's proofs, the router
re-establishes the required owner evidence and retries conditional publication
within a three-attempt routing bound. If an action update sees that change,
it verifies its outputs against the new route before attempting the update.
An ambiguous transaction response still requires observing the catalog
before deciding how to proceed.

The coordinator checks receipt coverage at a scan barrier and walks pages
of up to 64 rows under both the prepared CONFIG revision and its worker
claim. It verifies destination copies and fills definite misses for moving
keys. Later receipts have already been subject to the destination-first
write rule. Cutover checks the worker claim and CONFIG revision again.
After interruption, use `quorum-status` to distinguish a still-pending
append, an abort on the original generation, and a committed successor.
Takeover uses the worker revision of a still-pending append. Operator abort
uses its CONFIG revision and can proceed with the target unavailable.
A new prepare after abort requires a zero repair count, checked atomically
against degraded publication on the active placement.
[Growth and recovery procedure](QUORUM_GROWTH.md)

Use matching growth-capable router, coordinator and owner binaries before
the first prepare. Generation-one routers built before catalog growth only
understand the original CONFIG encoding and revision. Once a prepare changes
that record, older routers fail the catalog configuration check. An abort
also advances its revision and records history, even
if generation 1 remains active. Keep those older binaries out of service
after a placement transition and preserve the catalog and bootstrap together.

### Verify on the destination owners

Run `quorum-grow` or `quorum-resume` with `FORGE_LOCAL_VERIFY=1` on
trusted loopback after enabling it on all three standard destination
owners. Use `guest-quorum-grow` or `guest-quorum-resume` with the same
setting on the isolated links in a `guest-lab` build. Preserve the
destinations' enrolled volumes and ports during any restart. Keep the
flag unset or `0` for quorum init, router, status, prepare and abort.
Quorum-serving reads, action validation and background repair retain
their streamed checks.

This process-local choice works with strict and two-copy catalogs.
Keep `FORGE_MIRROR_ACKS` matched to the immutable enrollment. Every append
still verifies all three pinned destination copies, paces the same
logical bytes and checks the same placement and worker fences. Objects
remain limited to 16 MiB. The owner freshly verifies the whole object's digest and
length and returns one compact receipt with its pinned identity and
successful terminal status. Definite misses trigger a verified source
ByteStream read, uploads to missing destinations and a check of each
new copy. The worker uses compact receipts for destination checks and
ByteStream for transfers.

A missing verifier, malformed receipt, wrong owner, corrupt object or
unavailable peer stops the worker's checks before it can commit the
successor. The worker does not fall back automatically to streaming.
Inspect `quorum-status` with the flag unset or `0`. Confirm the same
append is still pending. To switch to streamed verification, keep the
flag unset or `0` on the replacement worker. Run `quorum-grow` when
`worker_revision` is null. If the claim exists, stop and reap the
previous worker and use `quorum-resume` with its exact recorded revision. [Worker commands and operational limits](QUORUM_GROWTH.md#verify-copies-at-the-destination-owners)

The [four-plan guest traffic trial](../test/guest/quorum-growth/vm/TRAFFIC.md)
uses otherwise identical strict catalogs and opt-in destination owners
with the worker toggled between compact receipts and streamed checks.
Its paired NIC snapshots cover source, destination and voter traffic
across one worker interval on a single physical host.

## Reproduce

Run in a disposable Linux environment with procfs, loopback and a private
temporary volume. Set `ETCD` and `ETCDCTL` to the local 3.7.5 executable paths.
Use the locked dependency cache and the default Cargo target directory.

```sh
cd native/service
cargo test --locked --offline --test catalog_presence --test quorum_contract
cargo test --locked --offline --bin forge-service frontend::cluster::catalog
cargo test --locked --offline --features guest-lab --test quorum_cli_lab
cargo test --locked --offline --example quorum-load --example quorum-probe \
  --example quorum-audit --example quorum-guests --example quorum-drill \
  --example quorum-growth-probe
cargo build --locked --offline --release --bin forge-service \
  --example quorum-drill --example quorum-probe
target/release/examples/quorum-drill "$ETCD" "$ETCDCTL" \
  target/release/forge-service target/release/examples/quorum-probe --cold-recovery
cd ../..
sh test/guest/quorum/test-restart.sh
sh test/guest/quorum/test-voter.sh
```

See the [process drill](../native/service/examples/quorum-drill/README.md),
[wire probe](../native/service/examples/quorum-probe/README.md),
[independent catalog audit](../native/service/examples/quorum-audit/README.md)
and [two-router workload](../native/service/examples/quorum-load/README.md).
The fixed-placement drill exercises restart and outage behavior. Use the
[growth procedure](QUORUM_GROWTH.md) and
[growth probe](../native/service/examples/quorum-growth-probe/README.md)
for the prepared and committed placements.
For the volume trial, use the [guest boot contract](../test/guest/quorum/GUEST.md),
[voter restart sequence](../test/guest/quorum/voters.md) and
[saved receipt verifier](../native/service/examples/quorum-guests/README.md).
The host supplies the isolated VM launcher, network switches and disk images.
The scripts do not provision hosts or cloud infrastructure.

## Evidence and remaining risks

The historical fixed-placement Linux ARM64 run at `a43dae6` used two router processes on one guest,
three owner guests and three voter guests. All seven rebooted on their own
volumes. The reader accepted 14 distinct boots and 21 direct owner probe
receipts. One voter and one router could be restarted. Losing two voters
prevented publication of four fresh records. All 24 prior records remained
readable after restart and through single-owner loss. New writes without
the third owner were refused. The companions on two stores remained
invisible through the routers.

The cold catalog contained 72 blob receipts and 24 actions at revision 98.
Both routers and the separate catalog audit agreed on all eight concurrent
action outcomes. The resulting catalog held 144 receipts, 32 actions and
7,494 action bytes at revision 194. The two private networks reported
140,683 and 50,628 packets in the first boot and 79,076 and 40,754 after
reboot, with zero drops and retries. Timing and network counters depend on
the launcher. All guests shared one host.

In the independent owner restoration test at `399a2ae`, the fixture evicted
and reopened one copy separately for each API. Both retries restored exact
bytes on all three owners with one metadata lookup and no revision change.
The earlier batch path needed two lookups. This saves an RPC for that test
case. No throughput claim follows from the count. The lost-reply fixture
also takes one voter down after preflight, applies a new receipt on another
and discards the reply. The original router returns unavailability. A new
router reads the exact bytes and a subsequent retry leaves the revision,
usage and single receipt unchanged.

The next gates are simultaneous owner and voter failure, publication and
growth under sustained contention, catalog pressure and recovery, measured
metadata cost, voter membership changes and physical host failure. In particular the single
usage row serializes unrelated commits. Measure its impact before increasing
the fixed quotas. See the [decision record](decisions/0018-shared-catalog.md)
and [production gates](PRODUCTION.md).
