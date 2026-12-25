# Online replacement of one local mirror

**Proposed.** The code references below are pinned to
`b5d6cbdf696290c8f5a3769907fcb2aa43edd629`. The companion survivor drill is
`d0a24c1bd07e9d6a14843b947a90fe0294001e96`. Both revisions contain preflight
fixtures.

## Decision and scope

Replace one unavailable owner in one standard three-owner group. Keep the
bucket map, group order, ports and action namespace fixed. Publish generation
`g + 1` with exactly one new member identity. A single running local authority
owns the operation. Use the explicit two-ack policy so the original survivors
can accept writes while the missing slot is fenced. Readiness here means the
existing clients can keep their connections and make progress through a planned
replacement with healthy survivors and candidate. A fault or capacity refusal
can still cause retryable errors. Strict three-ack deployments already refuse
writes to the affected group with one owner unavailable. Authority loss halts
forwarded traffic until strict recovery.

The first profile uses trusted loopback listeners and the authority's existing
same-UID control model. Keep every CAS and action writer behind the authority.
Two or more ordinary forwarding frontends can stay connected to that authority
throughout. Launch those frontends with sharing and RAM disabled for the first
trial. Owner processes and offline tools stay under the same supervisor's
control. Disallow direct owner mutation, retention, eviction, compaction,
another placement change and out-of-band volume replacement during the attempt.
This relies on the cooperative local deployment contract. Listener refusal and
the replica pin identify observations within that contract. They cannot prove
that a volume is permanently fenced or identify a byte-for-byte clone.
[Cluster architecture](../ARCHITECTURE.md#static-cluster-mode) ·
[Production gates](../PRODUCTION.md#evidence-required-before-release)

## What is available today

- Preflight confirms the live authority's membership, reads at most 128 index
  rows and one lookahead from each pinned survivor, and returns an exclusive
  cursor for the observed union. The companion drill adds a second missing-port
  probe and varies the inventory across a saved cursor. Use this evidence for
  planning. Payloads, keys held only on the unavailable owner and the durable
  action closure still require independent evidence.
  [Preflight](../../native/service/src/frontend/cluster/replacement.rs#L126) ·
  [Two-owner merge](../../native/service/src/frontend/cluster/union.rs#L47) ·
  [Operator contract](../MAINTENANCE_COMMANDS.md#command-examples)
- Offline `rebuild` pins both source stores, copies verified CAS, checks affected
  actions and publishes a replacement identity at the original port under the
  exclusive placement lock. Its data checks assume exclusive ownership of the
  affected stores. Running the same copy against changing inventories would miss
  admissions behind its cursor.
  [Offline rebuild](../../native/service/src/frontend/cluster/rebuild.rs#L225)
- Live growth supplies an authority-only admission bridge, old-route drain and
  prepare, rename, finalize sequence. Its copy and routing predicates currently
  describe an append. Replacement needs a same-group successor route and an
  explicitly fenced slot. A fresh owner bound at the original port rejects the
  retired pin, and the current router treats that rejection as fatal even in
  two-ack mode.
  [Live transition](../../native/service/src/frontend/cluster/live.rs#L189) ·
  [Identity admission](../../native/service/src/incoming/admission.rs#L98) ·
  [Failure classification](../../native/service/src/frontend/cluster/availability.rs#L12)

## Protocol

1. **Persist intent and exclude the retired slot.** Pin the current authority
   receipt, all three current identities and the candidate identity assigned
   durably on a fresh dedicated volume. The operator stops the retired process
   and disables its automatic restart. The authority checks the expected
   generation, the absent listener and both pinned survivors. Reserve one
   placement attempt through the existing coordinator and placement fence.
   Publish and sync the authority-only predecessor envelope, persist its
   exact plan in the action store, then install a route that skips the retired
   slot on every path. Keep this omission specific to that slot. Drain earlier
   readers, foreground writers and repair workers that could still contact it
   before allowing the candidate to bind. Drain guards follow admitted work
   through cancellation and blocking commits. Keep the original volume intact.
   During staging only the replacement worker and
   bridged mutations address the candidate, each with its own expected pin.
2. **Install the write bridge before inventory.** With the candidate bound at
   the retired port and checked against the plan, switch admission for the
   affected group to the bridge and drain operations admitted under the
   preceding masked route. Affected `BatchUpdateBlobs` items and ByteStream
   writes now commit on the candidate first, then both survivors, before
   acknowledgement. Select the bridge by affected group and slot even when the
   key maps to the same group on both routes. Preserve the existing degraded-write
   debt contract while `g` is committed.
   An action update whose closure touches this group must synchronously verify
   all those outputs on the successor triple before committing the action. If
   it cannot establish the copies within the existing request budget, refuse
   the update for retry. Reads use the committed route's surviving pins. Keep
   `FindMissingBlobs` and `QueryWriteStatus` scoped to their committed-route
   rules and repair debt. Count the candidate for public write status only once
   its identity is published.
3. **Copy and verify the union.** Walk both survivor indexes with the checked
   common frontier and one bounded page per owner. Accept historical rows only
   for an actual past assignment and advance past them without copying them.
   For every current row verify exact digest, size and clean terminal success
   on the successor triple. Use a verified surviving payload to fill a missing
   candidate or surviving copy. A corrupt copy that the ordinary immutable
   writer cannot repair, conflicting sizes, an unknown placement or a missing
   verifiable source blocks publication. Read back each new copy after durable
   acknowledgement. Retain the canonical empty-blob handling and count only
   indexed objects in the inventory. Inventory, a successful write reply and
   an acknowledged digest count are distinct pieces of evidence.
   [Inventory validation](../../native/service/src/frontend/cluster/union/observed.rs) ·
   [Verified copy primitives](../../native/service/src/frontend/cluster/stream.rs#L39)
4. **Audit actions and carry repair debt forward.** Walk stored actions by
   `(digest, size)` in bounded pages and decode them with the existing dependency
   reader. For each dependency assigned to the replaced group, verify all three
   successor copies. Compare against the exact stored closure, including
   supported file and log references. Reject unsupported action formats and
   unresolved dependencies. Concurrent updates are covered by the same bridge
   and checked before commit, including updates behind the audit cursor. Pause
   ordinary repair dispatch and retirement for this group from the initial
   fence through publication. Walk its capped durable debt by key and size as
   additional closure evidence. Every recorded object must verify on the
   successor triple, including tickets for keys absent from the survivor union.
   Tickets appended during the audit are covered by the bridge. Keep the debt
   entries. After cutover the normal worker may retire one only after a fresh
   check of all three successor pins and an exact receipt check at deletion.
   [Live action audit](../../native/service/src/frontend/cluster/live/audit.rs#L17) ·
   [Generation check at retirement](../../native/service/src/frontend/cluster/availability.rs#L166)
5. **Publish once.** Elect publish or abandon under the same mutation fence.
   Publication requires completed inventory, action and debt walks, a live
   bridge still enforcing the three-copy rule, and matching source receipt and
   candidate pin. Fence new mutations for the final handoff and drain
   outstanding affected mutations to a bounded deadline. Keep reads and
   unrelated work on the authority. Durably prepare the exact successor, sync
   the staged membership, rename it, sync the
   directory, then finalize the receipt. Keep the mutation gate closed until
   the serving route and admission pin both reflect the new receipt. Check the
   admitted epoch again at the commit boundary for work that can outlive its RPC.
   Acknowledge the control operation from the finalized receipt. An uncertain
   durable boundary requires fenced restart and recovery before serving either
   route.
   [Receipt protocol](../../native/service/src/store/placement.rs#L117) ·
   [Membership sync and rename](../../native/service/src/frontend/cluster/members.rs#L233)

The copy argument requires append-only stores and a completed drain. Any
pre-bridge acknowledged object has at least one copy on the two survivors,
assuming the advertised prior two- or three-copy durability and loss of only
one intact owner. The two-survivor scan covers those copies. A later
acknowledged write has all three successor copies before exposing success, even
when its digest sorts behind the scan. The same split applies to existing and
new action rows. A lost-slot-only object that was never acknowledged may be
unrecoverable. An incomplete or cancelled write may leave valid extra CAS
bytes. The proof concerns acknowledged data and usable action closures.

Keep the canonical port and mask its old slot during staging. A spare port
would need a new persisted port mapping or another handoff. The synchronous
bridge makes the scan safe under writes without a new catalog or dirty-key
journal. Repeating an inventory pass alone leaves the same cursor race.

## Durable state and retry

Use one bounded checksummed replacement record in the existing local action
index. Bind a monotonically allocated operation ID to the exact current and
successor receipts, group and slot, unchanged port, retiring and candidate pins,
and policy. Keep the active record and the last resolved ID and outcome. The
same request can query or resume the existing record. Reusing its ID for a
different candidate or starting from a stale receipt fails. The current
membership file is the publication selector, with the action-store receipt as
its durable fence. Use the same placement lock for offline tools and the
authority coordinator. Provision the phase-aware binary across these entry
points before enabling the profile. Require strict authority reopen and check
the exact intent before the serving socket accepts requests. The homogeneous
profile requires one supervisor that pins capable binaries. A mixed-version
deployment additionally needs a tested format or launch fence that rejects old
authority and offline tools before they can mutate a staged store.

| Durable state | Recovery and allowed admission |
| --- | --- |
| Active `g`, canonical membership, no intent | Ordinary pinned routing. A missing original owner uses the configured two-ack path with durable debt. |
| Predecessor envelope for `g`, no intent | Strict reopen may record the exact envelope intent after checking the current receipt, operation ID and growth exclusion. Then restore the mask. |
| Masked `g`, matching envelope and candidate intent, no prepared successor | Restore the mask before serving. The candidate can resume only with its recorded identity and the bridge reinstalled before a fresh walk from `start`. Abort can leave the masked two-ack route serving while the candidate process or volume is removed by the operator. |
| Masked `g`, abandoned attempt | Persist invalidation before resuming old-only admissions. A staged volume remains associated with its failed attempt. Clear the mask only after fencing that candidate endpoint and confirming the original pinned owner, or begin a newly fenced attempt. |
| Prepared `g → g + 1`, membership still `g` | Retire the stale prepare before admitting old-only writes. Retain the mask and restart the scan if resuming copying. A resumed attempt cannot use the old audit or cursor as certification. |
| Prepared `g → g + 1`, membership exactly `g + 1` | Strict reopen can finalize only that successor. Atomically clear its intent and record resolution with the new receipt. Retain debt for verification under the new pins. A temporarily absent successor follows the ordinary two-ack outage rules. |
| Active `g + 1`, resolved attempt | Report the committed generation for an exact operation retry. Reject stale commands. The retired pin never re-enters this generation. |
| Torn record, unknown phase, wrong pin, missing receipt or unmatched membership | Fail closed and preserve all volumes. Require inspection and bounded recovery through the existing receipt model. |

Abort and publish compete on one authority-owned decision. A failed staged
write may fall back to the masked two-ack route only after publication has been
ruled out and proof invalidation has committed. If publication won, return a
retryable error and resolve through strict reopen or the finalized route.
Restart copying from the first page after authority loss or invalidation. Exact
immutable retries can reuse verified partial candidate data for the same
operation. A different operation starts with a fresh volume. A lost control
reply is resolved by inspecting the operation ID and receipt. The first
version needs no persistent scan cursor or per-object write journal beyond the
existing repair queue. [Strict reopen](0014-reopen.md) ·
[Membership recovery](../MEMBERSHIP_RECOVERY.md#action-database-receipt)

## Concurrent frontends and operating bounds

Use authority-forwarding frontends for the first release gate. Static
`cluster-edge` keeps placement leases and dispatches owner traffic directly.
`cluster-live-edge` refresh currently permits append-only identity prefixes and
its delegate pin changes on replacement. An idle live edge may hold no lock,
so a successful exclusive lock alone provides no evidence that such edges
are absent. The supported deployment must keep both direct-routing profiles
out of service for this operation. A later direct-edge profile needs a durable,
exact predecessor-to-successor handoff, a pinned authority delegation path
through the transition, and proof that old lease holders cannot admit writes
or acknowledge completion after cutover. Current direct-routing edges require
a separate upgrade for this feature.
[Follower pin and reload](../../native/service/src/frontend/cluster/live/follow.rs#L24) ·
[Edge contract](../EDGE.md#live-edges)

Use one paced copy worker and bounded pages. Reuse the existing background
permit that leaves a foreground transfer slot free. Hold at most one 16 MiB
standard object payload per copy, and verify peer data with bounded streaming
buffers. Use the existing 128-row inventory, 32-row action and 16-row repair
pages. Release action-index readers before owner calls. Keep the repair queue's
65,536-item capacity and refuse admissions on exhausted storage or debt headroom.
Do not hold the action store write lock over network I/O. The placement lock
can serialize the whole attempt in the forwarding profile. It does not gate
foreground RPCs there. Bound its acquisition and each drain, network call and
retry. On sustained contention, yield or fail the operation and retain the
masked route. Record copy/readback bytes, pinned proof failures, peak memory,
debt pressure and foreground p95/p99 and refusals through cutover.
[Background transfer permit](../../native/service/src/frontend/cluster/repair.rs#L25) ·
[Repair queue accounting](../REPAIR_STATUS.md)

## Failure matrix and evidence to collect

| Fault or interleaving | Required observable outcome |
| --- | --- |
| Selected port still listening, stale generation, reused identity or wrong candidate | Preparation refuses before any membership change. During copying every candidate RPC is bound to the enrolled pin. |
| Old RPC paused across mask or bridge install, including cancelled handlers with blocking work | No candidate bind or baseline scan until the relevant old work has drained. Old repair completion cannot bypass the deletion fence. |
| New writes sort before, at or after the inventory cursor | Verify every acknowledged digest and size on all successor owners, regardless of the page on which it appeared. |
| Two forwarding frontends keep mixed CAS and action streams active | Clients retain endpoints across cutover. Verify successful results, action closure and absent keys independently. Bound retryable errors and pauses. |
| One survivor disappears, stalls or supplies a wrong identity or size | Copy and publication stop. A single survivor cannot establish two-copy admission. No successful wrong bytes or inferred inventory coverage. |
| Candidate goes full, disconnects mid-stream or fails readback | No successor proof for that work. Either retain the mask with a durable abort or finish an already elected publication through recovery. Establish the exact outcome before retry. |
| Missing debt object or action dependency, damaged payload, unsupported action or replacement of an audited action | A failed proof blocks commit. A successful concurrent action update proves the exact successor closure before publication. |
| Control client disconnects or two operators race | At most one receipt advances. Cancellation cannot undo a selected durable publication. Exact retry returns its state, with no second replacement. |
| Kill before intent, after mask, mid-copy, or after prepare before rename | Strict reopen keeps `g`. Resume with the mask and a fresh full pass or complete a durable abort before old-only writes. |
| Kill or sync failure after rename, during directory sync, or during final receipt commit | Reopen the exact durable `g` or exact prepared successor. No mixed routing, no stale readiness and no acknowledgement of an unresolved commit. |
| Old owner returns on the same port after activation, or a stale worker finishes | Only the new identity can answer that slot. No old worker can retire debt using an earlier route. Continue safe reads from pinned survivors. |
| Queue saturation, lost acknowledgement or authority restart after cutover | Refusals remain bounded. Restart follows the committed receipt, independently verifies all acknowledged CAS/action dependencies and eventually retires only proven debt. |

Start with a disposable three-owner fixture and two forwarding frontends. Keep
an external test ledger of every acknowledged object and action version. Include
degraded writes made before prepare, asymmetric survivor inventories, missing
content referenced by an action, and stable checks on an unrelated group when
adding that case. Probe each volume directly after a strict restart. An online
replacement run, persistent-volume interruption trials and independent-host
availability measurements remain open. Use the existing preflight and
replacement verification commands as the baseline for these checks.
[Focused verification commands](../VERIFICATION.md#replacing-a-mirror)

## Storage boundary implemented first

The Rust `Store` owns the intent and the last resolved operation. The caller
allocates the next operation ID from `replacement_state` and derives the plan
with `Members::replacement_plan` while holding the authority's placement
fence. An exact retry uses the same `ReplacementIntent`. `prepare_replacement`
is reserved for a coordinator that has already established the mutation fence
and completed successor verification. `abandon_replacement` and
`resolve_abandoned_replacement` take the freshly validated published receipt.
The coordinator must fence the candidate endpoint before resolving the abort.

The intent and a second, checksummed placement receipt row commit together.
The second row makes the previous single-row authority reader refuse the store
while the intent is active. The prepared receipt and intent phase share one
transaction. Finalization records the new receipt and the resolved operation
and removes the active fence in one transaction. Growth, offline maintenance
and repair ticket retirement are fenced while an intent is active. The
initial storage guard preserves all repair tickets. A future coordinator can
narrow that fence to the affected group after it carries the group proof into
the retirement transaction.

Strict two-ack reopen can finalize the exact prepared successor after
validating its pins and placement. An exact authority-only predecessor
envelope can resume the masked route with RAM and edge repair disabled.
Startup drains shared placement leases for up to one second, rechecks the
layout and membership under the
exclusive lock and holds that lock through process shutdown. The retired slot
has no outbound channel. Successful presence and upload status checks require
both survivors. New writes require both acknowledgements and durable repair
debt. Verified payload reads can use one survivor.
QueryWriteStatus retains the local two-ack rule that a two-copy observation
without a repair ticket requires upload retry. Growth and the repair worker
are suspended while the mask is active. Existing debt remains durable.

The first profile uses ordinary forwarding frontends. The placement lock
blocks new direct read leases while the authority runs and the envelope
fences direct readers after that lock is released. The online coordinator
still needs to drain
existing authority route snapshots and their transports before admitting a
candidate, install the verified successor write bridge, copy and audit the
complete closure and publish the exact successor. There is no operator
mutation command for this stage.
[Storage state and transactions](../../native/service/src/store/placement/replacement.rs) ·
[Authority restart guard](../../native/service/src/frontend/cluster/replacement/authority.rs)

Run the focused Linux tests with
`cargo test --offline --locked --manifest-path native/service/Cargo.toml --bin forge-service frontend::cluster::replacement`.
They cover all three masked slots, serial and parallel mirror waves, a second
outage, the retained repair ledger, stale placement leases and growth exclusion.

### Gate before starting replacement on a running authority

An idle live edge can hold a confirmed route with no placement lease. While
the authority holds the exclusive lease, that edge delegates reads. If the
authority exits with an active redb intent and unchanged membership files,
the next read can obtain a current lease and dial the retired slot directly.
The owner pin still protects reply integrity, but a candidate listening on that
port can receive the connection. A successful exclusive lock and a durable
redb intent therefore cannot establish the required transport fence.
[Lease selection](../../native/service/src/frontend/cluster/live/follow.rs) ·
[Loopback witness](../../native/service/src/frontend/cluster/replacement/mask_tests/stale_edge.rs)

The versioned authority-only envelope in `members.v1` retains the canonical
predecessor bytes and binds the operation ID, predecessor receipt,
replacement slot, candidate pin and successor fingerprint. The publisher
syncs the file before rename and syncs the directory afterward under the
exclusive placement lease. It must finish both before committing the index
intent. An exact retry repeats both syncs. The lease leaves `placement.v1`
and its lock inode in place. Cached edges see a changed member file and
reject the unsupported format before consulting their serving confirmation.
New edges also reject it.

Strict reopen syncs and revalidates the envelope under the exclusive lease
before consulting its operation record. With an envelope and no active
intent, the index can begin the exact recorded operation if its current
receipt and next operation ID match and no growth preparation is pending.
A matching active record restores the mask and retains all repair debt.
A prepared record with the envelope still in place becomes abandoned before
masked service resumes. A canonical predecessor with active intent, a stale
or conflicting envelope and an envelope for a resolved operation all refuse
startup. The exact prepared successor in canonical format can still finalize
after publication. An unreadable committed file refuses startup even when
the staging file is intact.

The running authority also needs a retirement gate shared by old route
snapshots and their owner transports. Stop new connections for that owner
before waiting for prior connectors, sockets, handlers and blocking work to
drain. Keep surviving owner channels and foreground permits in service. A
bounded drain timeout leaves the replacement unacknowledged and fenced.
Require the exact same request before resuming. Test a crash between every
durability boundary, a cached edge during the entire outage, and a held old
connection before enabling candidate startup.

The Linux witnesses use the `stale_edge` test filter on the command above.
The intent-only control allows the obsolete connection to reach a reserved
loopback port. The real envelope requires refusal both before and after the
index intent commits. The envelope unit fixtures inject sync errors on both
sides of rename and check recovery and refusal. These are file-state and
process-loss checks. Host power interruption and the running authority
transport drain still need separate fault trials.
