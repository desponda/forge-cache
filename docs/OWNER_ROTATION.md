# Replace a lost disk while two frontends keep serving

Use this procedure for a **rolling one-copy fleet** with a standard, large
or turnover layout, including [mixed-size cycle](DISPOSABLE_CYCLE.md), on a
trusted Linux deployment. A replacement changes one CAS
destination. It starts empty. The other disks keep their contents. A client
rebuilds outputs that existed only on the lost
disk. An affected upload can warn or fail during the outage. Losing a disk
after an action hit can still interrupt a download.

Use a stable disk for every control root and action store. Both the immutable
[layout](DISPOSABLE_CACHE.md#independent-action-shards) and the action roster
stay fixed. Give every edge a route to the pinned loopback ports on its host.
Exchange complete reports over a trusted operator channel. Never copy a root,
restore it from an earlier snapshot or let an unenrolled frontend serve
the same clients.

[Run the Bazel trial](TRY_ROLLING.md) first to see a healthy hit and a
local rebuild through replacement. It creates its own disposable setup.

## Set up the fleet once

Use fresh control roots. For each one run
`disposable-live-init FILE ROOT --rolling COUNT`, where `COUNT` is the number
of roots from 2 to 8. Use `disposable-live-id FILE ROOT` to recover a lost
initializer response. Pass the same comma-separated set of root IDs to
`disposable-live-bind FILE ROOT ROOT_IDS` on every host. Compare the returned
fleet digests before starting listeners. Start each with
`disposable-live-edge FILE ROOT PORT --fleet FLEET_SHA256`. For a
[large layout](DISPOSABLE_LARGE.md) or a [cycle layout](DISPOSABLE_CYCLE.md),
append `--spool DIR` using a separate
canonical, empty private directory per edge. Reuse that spool and root on
restart.
The root with the lowest lowercase hexadecimal ID selects each change.
An existing fixed fleet or single-directory deployment cannot be converted.

The commands below show two roots on one machine, with A as the proposer.
For separate machines run the commands where each root lives. Copy the
reports without editing them and keep the command arguments in the same order.
Use a new receipts directory for every change. With more than two roots,
include all active reports and give the proposer's prepared report to each
follower. Activation also needs one report per root.

## Check the current roster and fence the loss

Run with the same `FORGE`, `MAP`, and `ROOT` used by each edge. Keep receipt files outside the durable roots.

```sh
set -eu
umask 077
FORGE=/absolute/path/to/forge-service
MAP="$HOME/forge-action-shards/layout"
ROOT_A="$HOME/forge-edge-a/state"
ROOT_B="$HOME/forge-edge-b/state"
RECEIPTS="$HOME/forge-rotation-receipts"
mkdir -m 700 "$RECEIPTS"
"$FORGE" disposable-live-status "$MAP" "$ROOT_A" > "$RECEIPTS/a-before.json"
"$FORGE" disposable-live-status "$MAP" "$ROOT_B" > "$RECEIPTS/b-before.json"
```

Before proposing any change, keep durable copies of all prior active reports
on every root host outside the managed state directories. After prepare,
status can reissue the current receipt, never the previous one. Stop if
required evidence is lost.

Both reports must be active, identify the expected root and fleet, and agree on `generation` and `head_sha256`.
Confirm the failed slot and old pin in `cas` through eight slots (zero-based). Stop if a root is unavailable or the
reported placements differ.

Above eight slots the compact reports have `cas_count` instead. To recover
the ordered pins even with every CAS process offline, run on both roots:

```sh
"$FORGE" disposable-live-status "$MAP" "$ROOT_A" --roster
"$FORGE" disposable-live-status "$MAP" "$ROOT_B" --roster
```

Check each `roster.head_sha256`, phase, fleet and root ID against that
root’s active report. Require identical `roster.cas` arrays. Read
`OLD_PIN` after the equals sign in `roster.cas[SLOT]`. This rolling-only
diagnostic reads the durable head, including unreachable slots. It cannot
confirm availability or substitute for an adoption receipt.

**Fence the old disk and stop its writers before proposing a replacement.**
Confirm isolation on every route. An in-flight request may still use its earlier
placement. The command probes the candidate. The operator must establish that
the old process cannot return. Never reattach the retired disk or reuse its pin.

## Prepare a fresh candidate and select it

Choose a new port and fresh private directory on the intended volume. Keep it isolated from other writers and
running at its pinned port before selection.

```sh
NEW_DIR="$HOME/forge-action-shards/cas-replacement-01"
NEW_PORT=19120
mkdir -m 700 "$NEW_DIR"
NEW_PIN=$("$FORGE" prepare-member "$NEW_DIR")
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 \
  "$FORGE" "$NEW_DIR" "$NEW_PORT" > "$RECEIPTS/candidate.log" 2>&1 &
```

For a large layout use `prepare-member --large "$NEW_DIR"` and start the owner with
`FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=1`.
Use those settings for appended owners too. Both prepare and activate
verify the typed pin, large capability and writable inventory.
For a [turnover layout](DISPOSABLE_CACHE.md#grow-or-replace-turnover-owners-while-serving),
use `prepare-member --disposable "$NEW_DIR"` and start it with
`disposable-owner "$NEW_DIR" "$NEW_PORT" MAX_BYTES MAX_OBJECTS MAX_PARTS`.
The turnover pin and writable accounting are required at both steps.
For a [cycle layout](DISPOSABLE_CYCLE.md), prepare with
`prepare-member --large-cycle "$NEW_DIR"` and the three explicit quotas.
Start the candidate with the same quotas and `FORGE_LARGE_CYCLE_PIN`.
Both prepare and activate check the typed cycle identity.

Wait for the candidate to announce its loopback address. Selection checks
the pin, writability and empty store. Take `CURRENT_HEAD` and `OLD_PIN` from
the matching active reports. Set `SLOT` to the failed slot.

```sh
CURRENT_HEAD=copy-current-head-sha256
SLOT=0
OLD_PIN=copy-current-pin-for-slot
CANDIDATE="$NEW_PORT=$NEW_PIN"
"$FORGE" disposable-live-replace "$MAP" "$ROOT_A" "$CURRENT_HEAD" \
  "$SLOT" "$OLD_PIN" "$CANDIDATE" \
  "$RECEIPTS/a-before.json" "$RECEIPTS/b-before.json" \
  > "$RECEIPTS/a-prepared.json"
```

The first report selects the next roster. The follower still passes the
**previous active head** and both original reports, with the prepared
proposal last.

```sh
"$FORGE" disposable-live-replace "$MAP" "$ROOT_B" "$CURRENT_HEAD" \
  "$SLOT" "$OLD_PIN" "$CANDIDATE" \
  "$RECEIPTS/a-before.json" "$RECEIPTS/b-before.json" \
  "$RECEIPTS/a-prepared.json" > "$RECEIPTS/b-prepared.json"
```

Both roots must report the same prepared head, next generation and `cas` list. Do not start another proposal
after an error. Preserve roots, prior head and receipts until status is understood.

## Activate the proposal on every root

Set `TARGET_HEAD` to the **new** `head_sha256` in both prepared reports.
Start with both prepared reports, then pass A's active report to B with
B's prepared report.

```sh
TARGET_HEAD=copy-prepared-head-sha256
"$FORGE" disposable-live-activate "$MAP" "$ROOT_A" "$TARGET_HEAD" \
  "$RECEIPTS/a-prepared.json" "$RECEIPTS/b-prepared.json" \
  > "$RECEIPTS/a-active.json"
"$FORGE" disposable-live-activate "$MAP" "$ROOT_B" "$TARGET_HEAD" \
  "$RECEIPTS/a-active.json" "$RECEIPTS/b-prepared.json" \
  > "$RECEIPTS/b-active.json"
```

A prepared root reads the candidate and refuses writes to that slot.
Other slots remain writable. An active root accepts uploads to the candidate.
A held action check that relied on a changed slot must miss or reject the
update if the change is visible before proof completion.
Capture fresh status reports and verify the new head on every root.

```sh
"$FORGE" disposable-live-status "$MAP" "$ROOT_A" > "$RECEIPTS/a-final.json"
"$FORGE" disposable-live-status "$MAP" "$ROOT_B" > "$RECEIPTS/b-final.json"
"$FORGE" disposable-live-verify "$MAP" "$ROOT_A" "$TARGET_HEAD" \
  "$RECEIPTS/a-final.json" "$RECEIPTS/b-final.json"
"$FORGE" disposable-live-verify "$MAP" "$ROOT_B" "$TARGET_HEAD" \
  "$RECEIPTS/a-final.json" "$RECEIPTS/b-final.json"
```

Keep every owner directory, map and root. Missing data assigned to the new owner stays missing. An action with
missing output cannot be served as a hit. Rebuild missing artifacts through normal clients. Rotation creates no
replica and runs no background repair.

## Add capacity

Add storage more than once, in batches of **one to eight owners**, up to **1,024 CAS slots total**. A
rolling fleet can grow from one to two, then four, then five stores at
the original client addresses. Its action stores and control roots stay
fixed. There is no automatic copy or disk drain.

> [!IMPORTANT]
> Before a second addition, upgrade every running frontend and every
> copy of the operator CLI. Through eight slots, the second prepare
> writes a v2 roster before
> waiting for listeners to adopt it. Earlier binaries cannot open it.
> If an older listener delays adoption, upgrade it against its original
> control root, check status again and finish the selected proposal.
> Preserve the root. Rolling back the roster can lose access to uploads.
>
> **Before crossing eight**, even on the first addition, upgrade all
> participants to a version supporting v3. Check unique reachable ports on
> each host, including relays and frontend listeners, and budget descriptors
> and memory for all peers. The first wide prepare persists v3. It can make
> older cached artifacts unreachable immediately. Check every root after
> interruption and finish the selected plan using its original reports.
> After publication recover forward only. Earlier binaries refuse v3.

1. Collect fresh active reports at the **current** head from all roots.
   Use a new receipts directory for each operation. Keep the original
   map even if its initial owner pins have since changed.
2. Start only fresh, empty CAS candidates. Use the same preparation
   procedure as for a replacement. Use distinct pins and ports. Set
   `ADDITIONS` to one or more comma-separated `PORT=PIN` pairs.
3. Have the lowest-ID root prepare first. Each follower receives the
   prior active reports and the leader's selected proposal. For the
   two-root example with A as leader, run these commands.

```sh
ADDITIONS="$NEW_PORT=$NEW_PIN"
"$FORGE" disposable-live-prepare "$MAP" "$ROOT_A" "$CURRENT_HEAD" \
  "$ADDITIONS" "$RECEIPTS/a-before.json" "$RECEIPTS/b-before.json" \
  > "$RECEIPTS/a-prepared.json"
"$FORGE" disposable-live-prepare "$MAP" "$ROOT_B" "$CURRENT_HEAD" \
  "$ADDITIONS" "$RECEIPTS/a-before.json" "$RECEIPTS/b-before.json" \
  "$RECEIPTS/a-prepared.json" > "$RECEIPTS/b-prepared.json"
```

[Activate and verify](#activate-the-proposal-on-every-root) this head
on every root before another change. During preparation, uploads go to
the most recent active placement. After activation, new writes go to
the expanded placement. Keep earlier disks for the buckets they still own.
An old slot can be replaced after fencing, at the cost of its unique files.

Above eight, [each digest has at most two homes](decisions/0053-wide-rolling-cas.md).
During prepare a moving bucket reads the active writer then the candidate.
After activation it reads the new writer then the previous one. Other
buckets keep at most the most recent distinct previous writer as fallback.
Earlier copies can therefore miss on one edge while another still finds
them. Rebuild on a miss. If a successful owner upload loses its eligible
destination before the local acknowledgement check, the edge can report
unavailable despite stored bytes. It never resends the write.

Through eight, adding several stores together can reduce probes on a
cold miss. For example, growing from two to four to eight stores allows
at most three possible homes per key. Adding one store at a time from
one to eight allows up to eight. [See the placement costs](decisions/0052-repeated-growth.md#cost-and-alternatives).

## Replace one fenced owner from one admin host

The Linux `rolling-expand` companion can replace one CAS slot while the
edges keep serving. Build it as shown [below](#add-capacity-from-one-admin-host).
On the trusted admin host, keep exclusive control over fleet changes and
make all original control roots accessible. Keep the old disk and its
writers fenced through completion and across retries. Start a fresh,
empty, writable candidate of the same layout profile as described above.
Use its new port and pin. The flag records the operator’s affirmative
fence assertion. An unreachable address alone does not establish fencing.

Run `rolling-expand rotate FORGE MAP OLD_HEAD SLOT OLD_PIN PORT=PIN --old-owner-fenced OP_DIR ROOT ROOT [ROOT ...]`.
Use the absolute path of the trusted service executable for `FORGE`, the
exact current active head and the zero-based slot with its current pin.
Supply all two to eight enrolled roots in any order. Choose a new
operation directory on a durable local filesystem with Linux
`O_TMPFILE` and `/proc/self/fd` support, outside the control roots.
Keep that directory, the layout, the executable and the original roots
available throughout the operation.

The companion saves all prior active receipts before the lowest-ID root
prepares. Each follower needs the same prior reports and that exact
prepared proposal. Activation requires evidence from every root. Success
prints one `forge-rolling-rotate-v1` JSON report with phase `verified`,
the parent and successor heads, generation, replaced slot, root count
and ordered CAS roster. The count and the other slots remain unchanged.
The service verifies the active head on every root. This report does not
establish recovery of files whose only copy was on the lost disk.

If an invocation fails or its reply is lost after the operation directory
appears, run `rolling-expand rotate-resume OP_DIR` with the fence still in
effect. It reads the original roots and advances only the recorded
replacement. A conflicting head or receipt stops recovery. Keep the
evidence. A completed replay verifies the same head without a new
transition. If the original operation directory never appeared, inspect
all roots before starting again. Each service call has a 12-second limit
within a 120-second service-call budget per invocation.

Restore stalled prerequisites before resuming. If the candidate is lost
after prepare, use [the manual procedure](#if-the-selected-candidate-is-lost)
with the original proposal and fence the candidate separately. The
companion requires the candidate during prepare and activation. This
workflow covers a single trusted local fleet and leaves Kubernetes
admission, scaling and fencing to separate controls.

## Add capacity from one admin host

If every enrolled root is directly accessible on one Linux admin host,
the Rust companion can carry the reports through the same append steps
for standard, large, turnover and mixed-size cycle layouts. Run only one
operation per fleet at a time. Keep both edges running.
Start fresh owners of the layout's storage profile as above and use the current active head
from the fleet. Keep evidence on a durable local filesystem outside the
control roots. The evidence filesystem needs Linux `O_TMPFILE` and
`/proc/self/fd` support.

```sh
cargo build --locked --offline --release --manifest-path native/service/Cargo.toml \
  --example rolling-expand
EXPAND="$PWD/native/service/target/release/examples/rolling-expand"
OP="$RECEIPTS/append-1"
"$EXPAND" preview "$FORGE" "$MAP" "$CURRENT_HEAD" "$ADDITIONS" "$OP" "$ROOT_A" "$ROOT_B"
"$EXPAND" apply "$FORGE" "$MAP" "$CURRENT_HEAD" "$ADDITIONS" "$OP" "$ROOT_A" "$ROOT_B"
```

`FORGE` is an absolute path to the trusted service executable. Supply
every enrolled root exactly once, in any order. The companion accepts
two to eight roots and one to eight new CAS owners per operation, up to
1,024 CAS slots total. Preview checks the exact active head and complete
enrollment, then shows the proposed roster. It rejects additions that
reuse a current CAS port or pin, an original CAS port or pin (including
replaced members), or an enrolled action port or pin. It leaves the
operation directory absent and does not contact owners. The service checks candidate
identity, emptiness and writability during apply, including the typed
turnover or cycle pin and capacity for those layouts. For cycle layouts,
prepare the candidate with explicit byte, object and part limits and
start it with those same limits. See [the cycle setup](DISPOSABLE_CYCLE.md#provision-and-enroll).
The companion leaves edge spools, layout and action placement in place.

Above eight CAS slots, the companion reads `status --roster` separately
at each root and checks the root, fleet, head, phase, generation, parent
and count against that root's compact receipt. Only the original compact
receipt goes into the service's append barrier. A mismatch stops the
operation. Keep Bazel pointed at its existing edges throughout.

Apply publishes one immutable intent containing the layout digest, root
paths, prior head, exact additions and prior receipts before dispatching
prepare. It records each observed phase without replacing earlier
reports. Once the operation directory exists, continue it with:

```sh
"$EXPAND" resume "$OP"
```

Resume reads fresh status for every root. It recovers a lost response
when the live phase belongs to the exact approved append. Stop on
conflicting state. If a root is already prepared for this append, resume
its existing operation instead of starting another preview or apply.
Restore a stalled but unchanged prerequisite before resuming and keep
all evidence. If the service refused an incorrect owner type and neither
root advanced, retain the refused operation and use a new operation
directory with the corrected candidate and current active head. If initialization stopped before the
operation directory appeared, no prepare was sent. Inspect fresh
status before repeating apply. Leave any hidden staging directory for
inspection. The command bounds each service call to 12 seconds and its
service-call budget to 120 seconds per invocation.

Require the final JSON phase `verified`. It means the service verified
the same active head on every root. A later operation can advance that
head. This companion never enrolls, starts, replaces or fences stores.
If a selected store is permanently lost, use the fenced procedure
below. It also cannot certify remote host health or protect a later
download after owner loss.

### Reconcile to a desired roster

Supply the complete ordered roster of provisioned `PORT=PIN` identities,
including the exact active prefix. Use the active head from the whole
fleet and a fresh operation directory for the step.

```sh
EXPAND="$PWD/native/service/target/release/examples/rolling-expand"
"$EXPAND" reconcile "$FORGE" "$MAP" "$CURRENT_HEAD" "$DESIRED" "$OP" "$ROOT_A" "$ROOT_B"
```

An equal roster returns phase `unchanged` without creating a journal.
A larger roster adds at most eight owners using the same prepare, activate
and verify barriers as apply. The command rejects a stale head, changed
prefix, duplicate identity, shrink or more than 1,024 slots. It validates
reserved identities in the entire suffix before selecting the first step.
The service checks actual pins and readiness for each selected group.

After an uncertain result repeat the exact command with the same operation
directory. Its intent binds the predecessor, complete desired roster
and selected additions. The existing `resume` command can also finish
that saved step. Keep the journal and fix any reported prerequisite.
When the `verified` response has nonzero `remaining`, use its
`head_sha256` and a new operation directory to continue with the same
desired roster. For example, a desired count of 19 starting from eight
converges through 16 and then 19. The frontend endpoint stays unchanged.
Use one operator per fleet. This command does not discover or provision
owners and does not configure Kubernetes scaling.

### Converge in one invocation

Supply the same inputs as reconcile and one fresh operation directory
on durable local storage disjoint from the control roots. Serialize
all roster mutations for the fleet through one operator. The exclusive
lock covers this operation directory and its steps.

```sh
EXPAND="$PWD/native/service/target/release/examples/rolling-expand"
"$EXPAND" converge "$FORGE" "$MAP" "$ORIGINAL_HEAD" "$DESIRED" "$OP" "$ROOT_A" "$ROOT_B"
```

The command attempts successive appends of at most eight owners, so
eight to nineteen goes through sixteen. It saves a child journal per
step and checkpoints it only after all roots verify the exact
successor. Expect final phase `verified` with `remaining` zero. An equal
roster with a fresh operation path returns `unchanged` without a journal.

On failure or service-call budget expiry, keep the operation directory,
correct the reported prerequisite and repeat the exact `converge`
command, including the original head and desired roster. The command
validates saved receipt links and recovers the first incomplete step
before further changes. A completed retry rechecks the current roots.
A separate operation or legacy `resume` against a child can interfere
with recovery. The service-call limits are 12 seconds per subprocess,
120 seconds per step and 240 seconds per invocation. They do not bound
local I/O, directory sync or replay bookkeeping. Progress already
verified on the roots remains active across retries.

A plan needs at most 128 published children. The journal separately
allows 129 abandoned staging directories. At that limit the command
can recover an existing child or verify a completed plan. To create a
new child, stop every writer and inspect the hidden
`.rolling-expand-*` directories inside the operation directory.
Move confirmed unpublished stages to a private durable archive outside
the operation directory, preserving their contents and avoiding
overwrites. Leave the parent intent and every published `step-*`
directory in place. Then retry with the original arguments. An initial
parent create interruption can leave hidden stages alongside the
operation directory. Those siblings are outside this scan and must
also be retained for inspection.

### Check new owners before the first append

Use `--check-tail` when a fresh convergence should check the entire
new-owner tail before publishing its intent.

```sh
EXPAND="$PWD/native/service/target/release/examples/rolling-expand"
"$EXPAND" converge --check-tail "$FORGE" "$MAP" "$ORIGINAL_HEAD" "$DESIRED" "$OP" "$ROOT_A" "$ROOT_B"
```

The companion asks the first root in receipt order to verify the typed
pin, emptiness and writability of each candidate in batches of at most
eight. It uses one sweep within the initial 120-second service-call
budget, then rechecks the layout and exact active receipts of every
root. A failed check leaves the fresh operation path unpublished and
the roots unchanged by this command. Existing prepare and activation
checks still run. A candidate can disappear or change after the sweep.

An existing matching operation skips this fresh-only check even if the
flag is repeated. Preserve the saved operation and original arguments
on retry. The check writes no admission receipt and supplies no
enrollment or availability guarantee. The companion invokes
`disposable-live-check-destinations FILE ROOT HEAD ADDITIONS` once
per batch.

### Inspect convergence progress

Use the same exact arguments to inspect the operation without resuming
it. `ORIGINAL_HEAD` is the predecessor passed to the first `converge`
invocation. Keep that value on retries and queries, even when the
observation reports a later head. For a fresh operation directory,
supply the expected current active head.

```sh
EXPAND="$PWD/native/service/target/release/examples/rolling-expand"
"$EXPAND" converge-status "$FORGE" "$MAP" "$ORIGINAL_HEAD" "$DESIRED" "$OP" "$ROOT_A" "$ROOT_B"
```

The single JSON observation gives `desired_count`, `enrolled_count`,
`remaining`, and the head and generation underlying the enrolled count.
`pending` means no journal exists and all roots report the exact
predecessor. `active` means the requested roster is active and the journal,
if present, has a complete verification chain. `recovery` describes an
interrupted operation. A partial successor keeps the previous verified
count, even if all roots show the successor but saved verification is
incomplete. A successor may be counted before its checkpoint exists only
when all roots are active and its full saved verification evidence
agrees. `blocked` identifies the staging limit when a new child is
needed. Other ambiguity, including a busy journal, missing root, stale
head or conflicting predecessor evidence used by resume, fails with no
report. For a checkpointed child the query validates its sealed intent,
verified receipts, and checkpoint. Earlier intermediate reply files
are outside that historical check.

This query uses the existing status and roster commands with their
normal durability syncs. It reads the bounded operation journal without
syncing it, writing evidence, creating directories or advancing
placement. The query rechecks the root readings before reporting. Its
output is a conservative observation. It does not establish a new
durability guarantee, owner readiness, usable storage, or mutation
authority and cannot be used as an adoption receipt. Keep the original
operation arguments and journal for recovery. Status has a 120-second
service-call budget with at most two passes over the roots. Local
filesystem latency is outside that budget.

Use the [owner survey](#count-verified-owners-after-growth) at a shared active
head to distinguish verified enrollment from how many pinned owners answered
and how many reported writable segments on every inspected root.

Convergence consumes a roster of provisioned, pinned owners. Discovery,
Pod admission, endpoint binding and replacement after storage loss are
separate work. A Kubernetes scaling event alone does not invoke this
command. See the [process verification](VERIFICATION.md#desired-roster-convergence).

### Forecast lookup eligibility

On the Linux control host, supply every enrolled root and their exact
active head. Choose one or two comma-separated target widths. Each step
must add one to eight slots, up to 1,024 total.

```sh
"$FORGE" disposable-live-forecast "$MAP" "$ACTIVE_HEAD" 16,19 "$ROOT_A" "$ROOT_B"
```

The report compares both prepared and active views with the preceding
active view. `writer_changed_buckets` counts changes in the write slot.
`prior_home_removed_buckets` counts buckets that lose at least one
previously eligible home. `initial_home_unreachable_buckets` counts
buckets that cannot reach their initial slot, regardless of when that
slot stopped being eligible. These are counts over 65,536 routing
buckets. A slot number describes placement even if its store was
replaced. The counts do not describe contents, cache misses, or
rebuild rates.

For an initial width of eight, comparing `16,19` and `11,19` shows
5,176 and 7,525 buckets respectively without an eligible initial slot
at width nineteen. A particular workload can favor either schedule.
The forecast uses the existing published width history and stops
on missing, stale or split roots. It uses the normal status metadata
reads and syncs, rechecks placement in a final sequential sweep, and
issues no owner RPCs. This is a sampled observation. A root can advance
after its last sample, including before the command returns. The forecast
does not change placement, enroll any owner or authorize an append.
Choose the next step separately using the existing convergence procedure.

## If the selected candidate is lost

Fencing only finishes a proposal selected by the lowest-ID root while the candidate was reachable. It cannot
select another candidate or bypass wrong identity, capacity, timeout or ambiguous errors.

1. Stop and fence the failed candidate. Confirm its port refuses connections.
   Do not restart it or reuse its directory.

2. Preserve the exact leader prepared report and prior active reports. The follower can record only
   that proposal. Set `TARGET_HEAD` from the leader's prepared report. The
   first head argument is still the original active head.

```sh
"$FORGE" disposable-live-replace "$MAP" "$ROOT_B" "$CURRENT_HEAD" \
  "$SLOT" "$OLD_PIN" "$CANDIDATE" \
  "$RECEIPTS/a-before.json" "$RECEIPTS/b-before.json" \
  "$RECEIPTS/a-prepared.json" --finish-fenced "$TARGET_HEAD" \
  > "$RECEIPTS/b-prepared.json"
```

3. Once every root is prepared at that head, activate each with one current receipt per root and
   append `--finish-fenced "$TARGET_HEAD"`. For a single replacement, a
   reachable or indeterminate candidate makes this fail. For a multi-slot
   append, each reachable member must still pass the normal checks. At
   least one fenced endpoint must actively refuse a connection. Check
   every status after an uncertain response.

4. This activates a roster with an unavailable slot. Other slots can serve, but that slot has no
copy. Rotate it again from the new active head, using the current slot pin, fresh active reports, and another
fresh candidate. The lowest-ID root must select this next proposal.

If the lowest-ID root is lost before it emits a prepared report, no follower can invent a proposal. Recover the
original root. If it is lost afterward, preserve its prepared report and all prior receipts. Other roots may
continue only that exact proposal. Receipts cannot recreate a root or prove every edge is running. Never
initialize a new root to replace lost control state.

## Stop conditions and fixture

A stale head, wrong old pin, mismatched root or fleet ID, missing or repeated receipt, nonempty/wrong candidate,
or reachable fenced candidate is a hard stop. Preserve all roots, owner directories and receipts. Read status on
the original roots before retrying. Do not edit receipts, delete pending state, roll back one root, reuse a
failed disk, or start a second proposal before the first is resolved. There is no rollback command.

Reports depend on trusted transfer. The fleet has no consensus service. Reproduce the local
fixture on unprivileged Linux with Bash 4.4+, GNU coreutils, Bazel 7.6.1, an empty private scratch directory
with at least 1 GiB free, and a service binary from the checkout.

```sh
bash test/disposable-cache/rolling.sh \
  /absolute/path/to/forge-service /absolute/path/to/bazel \
  /absolute/path/to/empty-scratch
```

The default trial stops the owner cleanly and disables uploads during
the outage. Repeat with `--with-uploads` immediately after `rolling.sh`
and a new empty directory. That run kills the owner, checks the exact
affected upload warning, and verifies a warm read on the other edge before
restarting either. See [the observed outcomes](VERIFICATION.md#replace-a-live-one-copy-slot).

## Count verified owners after growth

Run this read-only survey from a trusted Linux admin host with access to
all enrolled control roots. Use the exact active head from matching status
receipts and the same service binary and sealed map used for the fleet.

```sh
EXPAND="$PWD/native/service/target/release/examples/rolling-expand"
"$EXPAND" owner-count "$FORGE" "$MAP" "$ACTIVE_HEAD" "$ROOT_A" "$ROOT_B"
```

Supply every enrolled root. The command verifies the active roster before
and after reading sequential eight-slot capacity pages. It emits one JSON
line. `observed_slots` counts distinct slots observed under the expected pin
at any root. `observed_on_all_roots` and `writable_on_all_roots` count the
respective intersections. `failed_slots` lists slots lacking a verified
observation at one or more roots. An observed write fence still counts as
an observation and never as writable. An owner timeout or identity refusal
can yield a partial report with `complete: false` and `all_writable: false`.
An invalid page, changed root, command error or whole-survey timeout
fails without a report.

The survey supports up to 1,024 enrolled owners and eight roots. That
bounds it to 1,024 sequential page calls and two status passes under one
120-second deadline. Pages cover at most eight slots and use at most 16 KiB
per reply. Large or slow surveys may expire before all pages are read.
Counts reflect sequential probes at one durable head. They do not attest
simultaneous capacity, live edge adoption, a client request, Kubernetes
readiness or safe scale-down.
