# Native maintenance command contract

For a [stopped team copy](TEAM_RESTORE.md), use Linux and keep the
source offline during capture. Record the returned digest separately.
Verification and restoration need that exact trusted digest. Restore
writes a new directory. It never replaces a previous installation.

These local commands use the Rust service binary from the same checkout. Keep the action directory and owner directories in membership order. For local mirrored maintenance, growth, replacement or reclaim, stop the router and every owner. A [disposable owner change](DISPOSABLE_CACHE.md#replace-a-lost-owner) requires a stopped router, live survivors and an isolated fresh candidate. For shared `quorum-reclaim`, stop only the source and keep the routers, voters and all other owners online. For [live expansion](LIVE_GROWTH.md), keep the authority and all owners running. Use the committed generation when requesting an append. Use `cluster-current` to reopen an independently managed authority. On Linux, see the [foreground launcher guide](LOCAL_CLUSTER.md) for strict startup, restarting the same cluster and live growth with external owners. Keep loopback endpoints trusted and use synthetic disposable data for the contract checks.

## Command examples

```bash
service=native/service/target/release/forge-service
"$service" explain "$BEFORE_JSON" "$AFTER_JSON"
"$service" economics "$BASELINE" --json
"$service" economics compare "$BASELINE" "$CANDIDATE" --html > "$REPORT"
"$service" cluster-health "$ACTION_DIR"
"$service" cluster-capacity "$ACTION_DIR"
"$service" inspect-cluster "$ACTION_DIR"
"$service" repair-status "$ACTION_DIR"
"$service" cluster-current "$ACTION_DIR" "$PORT"
"$service" local-cluster "$DIR" "$PORT" "$OWNER_PORT1" "$OWNER_PORT2" "$OWNER_PORT3"
"$service" disposable-init "$ACTION_DIR" "$OWNER_PORT1" "$OWNER_PORT2"
"$service" disposable-capacity "$ACTION_DIR"
"$service" disposable-capacity "$ACTION_DIR" --require-writable
"$service" disposable-replace "$ACTION_DIR" "$GENERATION" "$ROSTER_SHA256" "$SLOT" "$OLD_PIN" "$NEW_PIN"
"$service" disposable-router "$ACTION_DIR" "$PORT"
"$service" disposable-layout "$LAYOUT_FILE" "$CAS_MEMBERS" "$ACTION_MEMBERS"
"$service" disposable-bind "$LAYOUT_FILE" "$ACTION_PORT" "$ACTION_DIR"
"$service" disposable-actions "$LAYOUT_FILE" "$PORT" "$ACTION_DIR"
FORGE_DIRECTORY_OUTPUTS=1 "$service" disposable-edge "$LAYOUT_FILE" 0
# Separate large profile with dedicated owners and a private scratch directory
"$service" disposable-large-layout "$LARGE_LAYOUT_FILE" "$LARGE_CAS_MEMBERS" "$LARGE_ACTION_MEMBERS"
"$service" disposable-edge "$LARGE_LAYOUT_FILE" 0 --spool "$SCRATCH_DIR"
# Fixed turnover profile with dedicated CAS owners. Keep FORGE_* unset.
"$service" prepare-member --disposable "$OWNER_DIR"
"$service" disposable-owner "$OWNER_DIR" "$OWNER_PORT" "$MAX_BYTES" "$MAX_OBJECTS" "$MAX_PARTS"
"$service" disposable-turnover-layout "$TURNOVER_LAYOUT_FILE" "$TURNOVER_CAS_MEMBERS" "$ACTION_MEMBERS"
"$service" disposable-edge-capacity "$LAYOUT_FILE"
"$service" disposable-edge-capacity "$LAYOUT_FILE" --require-writable
"$service" disposable-live-init "$LAYOUT_FILE" "$LIVE_ROOT"
"$service" disposable-live-edge "$LAYOUT_FILE" "$LIVE_ROOT" "$PORT"
"$service" disposable-live-prepare "$LAYOUT_FILE" "$LIVE_ROOT" "$NEW_PORT=$NEW_PIN"
"$service" disposable-live-status "$LAYOUT_FILE" "$LIVE_ROOT"
"$service" disposable-live-activate "$LAYOUT_FILE" "$LIVE_ROOT" "$STAGE_SHA256"
"$service" disposable-live-capacity "$LAYOUT_FILE" "$LIVE_ROOT" --require-writable
"$service" team-copy capture "$ROOT" "$COPY"
"$service" team-copy verify "$COPY" "$EXPECTED"
"$service" team-copy restore "$COPY" "$EXPECTED" "$NEW_ROOT"
"$service" quorum-init "$CONFIG" "$E1,$E2,$E3" "$P1,$P2,$P3"
"$service" quorum-init-striped "$STRIPED_CONFIG" "$E1,$E2,$E3" "$P1,$P2,$P3"
"$service" quorum-router "$CONFIG" "$PORT"
FORGE_MIRROR_ACKS=2 "$service" quorum-pool "$CONFIG" "$PORT"
"$service" quorum-capacity "$CONFIG"
"$service" quorum-summary "$CONFIG"
FORGE_MIRROR_ACKS=2 "$service" quorum-replace "$CONFIG" "$GENERATION" "$PORT" "$OLD_PIN" "$NEW_PIN"
FORGE_MIRROR_ACKS=2 "$service" quorum-rebuild "$CONFIG" "$REBUILD_GENERATION" "$PORT" "$NEW_PIN" "$WORKER_REVISION"
FORGE_MIRROR_ACKS=2 "$service" quorum-reclaim preview "$CONFIG" "$GENERATION" "$SOURCE_PORT" "$SOURCE_PIN" 8 2 - "$OWNER_DIR"
"$service" quorum-inventory "$CONFIG" receipts 64 -
"$service" quorum-inventory "$CONFIG" actions 16 -
"$service" quorum-retire-action "$CONFIG" "$HASH" "$SIZE" "$ACTION_REVISION"
FORGE_MIRROR_ACKS=2 "$service" quorum-action-pressure preview "$CONFIG" "$GENERATION" "$PLACEMENT_REVISION"
FORGE_MIRROR_ACKS=2 "$service" quorum-action-pressure once "$CONFIG" "$GENERATION" "$PLACEMENT_REVISION"
FORGE_MIRROR_ACKS=2 "$service" quorum-action-pressure watch "$CONFIG" "$GENERATION" "$PLACEMENT_REVISION"
"$service" grow-live "$ACTION_DIR" "$GENERATION" 2 "$P1,$P2,$P3"
"$service" plan-growth "$ACTION_DIR" 2
"$service" estimate-growth "$ACTION_DIR" 2 0 32 start
"$service" replacement-preflight "$ACTION_DIR" "$AUTHORITY_PORT" "$GENERATION" "$MISSING_PORT" 128 start
"$service" enroll "$LEGACY_ACTION_DIR"
"$service" repair "$ACTION_DIR" "$SHA256" "$SIZE"
"$service" rebuild "$ACTION_DIR" "$PORT" "$SOURCE_A" "$SOURCE_B" "$EMPTY_DIR"
"$service" prefill "$ACTION_DIR" 2 "$P1,$P2,$P3" 128 "$NEW1" "$NEW2" "$NEW3"
"$service" grow "$ACTION_DIR" 2 "$P1,$P2,$P3" "$OLD1" "$OLD2" "$OLD3" "$NEW1" "$NEW2" "$NEW3"
"$service" reconcile "$ACTION_DIR" 2 0 32 start
"$service" scrub "$ACTION_DIR" 2 0 32 start
"$service" reclaim preview "$ACTION_DIR" 2 "$SOURCE_PORT" 8 start "$OWNER1" "$OWNER2" "$OWNER3" "$OWNER4" "$OWNER5" "$OWNER6"
"$service" maintenance preview "$OWNER_DIR" "$SHA256"
"$service" maintenance evict "$OWNER_DIR" "$SHA256"
"$service" maintenance trim "$OWNER_DIR"
"$service" maintenance compact "$OWNER_DIR"
"$service" check
```

`economics` reads [offline measurement windows](CACHE_COST.md). Unset
`FORGE_*` settings. To compare runs, match the corpus, client profile,
acknowledgement policy, currency and elapsed time. Use a new path for
the HTML report. Redirecting to an input file would truncate it.

`explain` compares two completed Bazel execution logs locally. It can run
while the cache serves builds. Use the output selector for a private,
digest-based report. [Collect and compare logs](CACHE_DIAGNOSIS.md#compare-two-builds-offline)

`disposable-edge-capacity` reads the immutable layout and samples its
pinned CAS owners while edges can keep serving. Set
`FORGE_PREFILL_SOURCE=1` on standard owners or `FORGE_LARGE_INVENTORY=1`
on dedicated large owners. Unset all `FORGE_*` variables for the inspection
command. The `forge-disposable-capacity-v1` report covers CAS owners only.
With `--require-writable`, the command prints the report before exiting
nonzero if any CAS owner cannot be sampled or reports a write fence.

For [turnover owners](NATIVE_CONFIG.md#fixed-turnover-cas-owners),
record the pin printed at preparation. Start each owner in a separate
terminal and enroll its port and pin in the turnover layout. Use the
ordinary mapped commands to bind and serve the action shards. Use the
fixed edge command or [rolling enrollment](DISPOSABLE_CACHE.md#grow-or-replace-turnover-owners-while-serving).

For [mixed-size cycle CAS](DISPOSABLE_CYCLE.md#provision-and-enroll), use
`prepare-member --large-cycle DIR` with the explicit sealed quotas. The
printed pin selects the dedicated role at serving startup.

Follow the [live disposable CAS procedure](DISPOSABLE_GROWTH.md) for the
order of commands and the shared local Linux state directory. Use the
exact stage digest returned by prepare to activate. The live capacity
command reports the current write owners.

For a two-root fleet, run each command on the intended root. Transfer one
prepared or active report for each enrolled root to the operator running
activation. Verification requires all active reports. See the
[fleet configuration](NATIVE_CONFIG.md#live-disposable-edge-fleet) for enrollment and recovery.

```bash
service=native/service/target/release/forge-service
"$service" disposable-live-init "$LAYOUT_FILE" "$FLEET_ROOT" --fleet 2
"$service" disposable-live-bind "$LAYOUT_FILE" "$FLEET_ROOT" "$ROOT_IDS"
"$service" disposable-live-edge "$LAYOUT_FILE" "$FLEET_ROOT" "$PORT" --fleet "$FLEET_SHA256"
"$service" disposable-live-prepare "$LAYOUT_FILE" "$FLEET_ROOT" "$NEW_PORT=$NEW_PIN"
"$service" disposable-live-status "$LAYOUT_FILE" "$FLEET_ROOT"
"$service" disposable-live-activate "$LAYOUT_FILE" "$FLEET_ROOT" "$STAGE_SHA256" "$RECEIPT_A" "$RECEIPT_B"
"$service" disposable-live-verify "$LAYOUT_FILE" "$FLEET_ROOT" "$STAGE_SHA256" "$ACTIVE_A" "$ACTIVE_B"
```

The same expansion procedure supports large layouts in both root modes.
Enable `FORGE_LARGE_INVENTORY=1` on the dedicated large CAS owners,
including additions. Give each large edge its own existing, empty,
private spool directory at a canonical absolute path. Standard layouts
reject `--spool`. With a fleet root, put `--fleet` before `--spool`.

```bash
service=native/service/target/release/forge-service
"$service" disposable-live-edge "$LARGE_LAYOUT_FILE" "$LIVE_ROOT" "$PORT" --spool "$SCRATCH_DIR"
"$service" disposable-live-edge "$LARGE_LAYOUT_FILE" "$FLEET_ROOT" "$PORT" --fleet "$FLEET_SHA256" --spool "$SCRATCH_DIR"
```

If the initializer reply was lost, recover the root ID from the existing
fleet root before or after binding.

```bash
service=native/service/target/release/forge-service
"$service" disposable-live-id "$LAYOUT_FILE" "$FLEET_ROOT"
```

The [rolling procedure](OWNER_ROTATION.md) uses a separate initializer
and fresh durable roots on a standard or large layout. It supports
replacing one fenced CAS slot at a time and adding storage repeatedly
up to 1,024 CAS slots (at most eight per step). Keep the prior active reports until every group
has adopted the same successor. [Upgrade all participants](OWNER_ROTATION.md#add-capacity)
before a second addition or crossing eight. To inspect even offline slots
use `disposable-live-status FILE ROOT --roster` on a rolling root.
[Forecast historical lookup eligibility](OWNER_ROTATION.md#forecast-lookup-eligibility)
before choosing the next one or two append widths.

On Linux, [`quorum-pool CONFIG PORT`](QUORUM_POOL.md) serves an enrolled
two-copy catalog on one fixed IPv4 loopback endpoint. Run it in the
foreground with `FORGE_MIRROR_ACKS=2` and a nonzero port. A surviving router
can accept new connections at that address while its sibling restarts.

For [permanent loss of one shared-catalog owner volume](QUORUM_REPLACE.md),
use `quorum-replace` with the active generation and a prepared new owner
already serving the original port. Use `quorum-rebuild` to continue an
interrupted rebuild at the installed generation. Run each command only
at the corresponding stage of the procedure.

For [historical copies in an expanded team cache](QUORUM_RECLAIM.md),
use `quorum-reclaim` on one stopped owner. Preview the batch before
applying it and check health and repair debt after rejoining.

Use `quorum-action-pressure` with an active shared large catalog and
`FORGE_MIRROR_ACKS=2`. Check the generation and placement revision before
running `preview`. Use `once` for at most one retirement or `watch` for
supervised polling. Retiring an action leaves its CAS receipts, owner
bytes and repair tickets in place. [Action pressure procedure](LARGE_ACTION_PRESSURE.md)

`reconcile` accepts 1–128 inventory rows and returns a cursor bound to group and membership. Repeat a successful page with its `next_cursor` until `done`; restart at `start` after a membership change. `reclaim` accepts 1–8 victims per page and requires every current owner directory in the exact membership order. Preview and apply both check current replicas. An apply can have committed earlier victims before a later error; preserve the failed page's input cursor for retry.

`maintenance preview` is read-only with respect to cache entries. `evict` removes one manifest and invalidates dependent action results; repeating it is safe. `trim` reclaims only an audited unpublished suffix. `compact` moves verified live chunks into bounded interior gaps. Keep the owner stopped for all four maintenance operations and reopen it to verify retained content after an error.

## Live replacement preflight

Keep the local action authority running and enable `FORGE_PREFILL_SOURCE=1`
on both surviving standard owners. Run `inspect-cluster` to get the committed
generation and the missing port's triple. Use that generation and the live
authority's listener port in the [preflight command](#command-examples).

Each call requires both pinned inventories and a refused loopback connection
to the missing port before and after sampling. Those checks share two seconds.
Each survivor reads at most 128 rows plus one existence check. The report
counts current objects and logical bytes observed on one or both survivors and
lists historical rows separately. A conflicting size or unavailable survivor
fails the page. Keep the input cursor on failure and retry it after restoring
the same pinned survivors. A new membership requires starting at `start`.

Use `next_cursor` until `done`, which exhausts the observed suffix. Objects
inserted before the cursor require a new pass from `start`. Missing-owner
contents, payload integrity, action closure and capacity remain unverified.
Follow [live replacement](REPLACE_LIVE.md) for a running standard two-ack
authority or use the offline `rebuild` procedure during downtime.

## Quorum growth and recovery

Use the immutable `CONFIG` from `quorum-init` and read status before choosing
an operation. Set `GENERATION` from the current placement and `NEW1`,
`NEW2`, and `NEW3` to the ordered destination ports. Use the same triple and
weight for every operation on that append.

```bash
service=native/service/target/release/forge-service
"$service" quorum-status "$CONFIG"
"$service" quorum-prepare "$CONFIG" "$GENERATION" 2 "$NEW1,$NEW2,$NEW3"
"$service" quorum-grow "$CONFIG" "$GENERATION" 2 "$NEW1,$NEW2,$NEW3"
```

Prepare reports `state=copying` without starting a worker. `quorum-grow`
can prepare the append itself and claims it before copying. A completed
cutover reports `state=active` and advances the generation. With no later
append pending or committed, an exact retry can report `already_committed=true`.

After an interruption, read status again. If a worker claim remains, stop
the previous worker and disable its restart supervision before using
`WORKER_REVISION` from `worker_revision`. To cancel a pending append, use
`CONFIG_REVISION` from `revision`. These are separate recovery choices. The
catalog rejects a stale revision or an append whose generation, weight or
ordered triple differs. Abort can proceed without reaching the destination
and leaves the active generation in place. An aborted or interrupted
transfer can leave data on the destination.

```bash
service=native/service/target/release/forge-service
"$service" quorum-resume "$CONFIG" "$GENERATION" 2 "$NEW1,$NEW2,$NEW3" "$WORKER_REVISION"
"$service" quorum-abort "$CONFIG" "$GENERATION" 2 "$NEW1,$NEW2,$NEW3" "$CONFIG_REVISION"
```

See [quorum growth](QUORUM_GROWTH.md) for the full workflow and
[quorum configuration](NATIVE_CONFIG.md#quorum-lab) for limits and format
compatibility. Keep the local action-directory tools on their own layout.

## Quorum receipt turnover

Follow [receipt turnover](QUORUM_TURNOVER.md) on an active standard
two-ACK catalog. Use the current generation and CONFIG modification
revision. Choose `enable` for the existing v3 mode or `protect` for v4.
Protection takes an unmarked route with turnover disabled or at v3,
advances the receipt serial once and stays enabled through later
marks and cancellations.
Treat these as separate commands and refresh the revision before every
step. `mark` takes one to 16 digest, size and receipt creation revision
triples. At a durable mark, `retire` requires a check for action
references and withdraws the marked receipts. `cancel` clears the mark
while keeping its receipts. Choose either retirement or cancellation.
After activation and before marking, `candidates` can suggest up to 16 rows
from one read-only cut. Review them before using the report's
`placement_revision` for `mark`.

```bash
service=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 "$service" quorum-turnover enable "$CONFIG" "$GENERATION" "$REVISION"
```

Alternatively, activate protection with v4-capable binaries and the
current unmarked CONFIG revision.

```bash
service=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 "$service" quorum-turnover protect "$CONFIG" "$GENERATION" "$REVISION"
```

Require `protected grace_seconds=60` and verify
`retirement_grace_seconds: 60` in `quorum-status`. In v4, a marked
dependency causes an ActionCache miss while ordinary CAS reads remain
available. Each protected `retire` validates the marked batch and
waits a full 60 monotonic seconds before rechecking the batch and
scanning dependencies. Restarting the command starts a fresh wait.
The interval is scoped to the retirement command. A client can still
hold a previously returned result after the interval ends.

```bash
service=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 "$service" quorum-turnover candidates "$CONFIG" 16
FORGE_MIRROR_ACKS=2 "$service" quorum-turnover plan "$CONFIG" 16
FORGE_MIRROR_ACKS=2 "$service" quorum-turnover mark "$CONFIG" "$GENERATION" "$REVISION" "$HASH" "$SIZE" "$CREATED"
FORGE_MIRROR_ACKS=2 "$service" quorum-turnover retire "$CONFIG" "$GENERATION" "$REVISION"
FORGE_MIRROR_ACKS=2 "$service" quorum-turnover cancel "$CONFIG" "$GENERATION" "$REVISION"
```

After turnover is enabled and any mark has cleared, sweep one stopped,
currently pinned owner at a time. Keep the other two owners in its
group and the quorum catalog reachable. Supply the owner port, its
directory and one to 16 digest and size pairs. Sweep checks that each
receipt and repair ticket is absent before and after its CONFIG fence.
After an error, inspect current status and the owner before retrying.

```bash
service=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 "$service" quorum-sweep "$CONFIG" "$GENERATION" "$REVISION" "$PORT" "$DIRECTORY" "$HASH" "$SIZE"
```

## Protected large quorum receipt turnover

Follow [large receipt pressure](LARGE_RECEIPT_PRESSURE.md) on an active
shared-large two-ACK catalog. Before activating v5, drain clients and
confirm all running or restartable Forge roles can read v5. Protection is
one-way. Use the current generation and CONFIG modification revision
with no mark or placement transition in progress.

```bash
service=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 "$service" quorum-large-turnover protect "$CONFIG" "$GENERATION" "$REVISION"
```

Require `protected grace_seconds=60` and confirm
`retirement_grace_seconds: 60` in `quorum-status`. The read-only
`candidates` and `plan` commands suggest up to 16 receipts. Plan totals
describe logical receipt bytes. Review the cohort and use the report's
`placement_revision` for `mark`. Each mark takes one to 16 exact digest,
size and receipt creation revision triples.

```bash
service=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 "$service" quorum-large-turnover candidates "$CONFIG" 16
FORGE_MIRROR_ACKS=2 "$service" quorum-large-turnover plan "$CONFIG" 16
FORGE_MIRROR_ACKS=2 "$service" quorum-large-turnover mark "$CONFIG" "$GENERATION" "$REVISION" "$HASH" "$SIZE" "$CREATED"
```

Actions that reference a marked receipt miss while ordinary CAS reads
remain available. Refresh the CONFIG revision after marking. Choose
`retire` to check the cohort, wait a full 60 monotonic seconds, then
recheck and scan for action references before withdrawing receipts.
Choose `cancel` to clear the mark and keep the receipts. A new retirement
attempt starts a fresh wait. Successful retirement frees catalog receipt
slots. Owner files remain on disk.

```bash
service=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 "$service" quorum-large-turnover retire "$CONFIG" "$GENERATION" "$REVISION"
FORGE_MIRROR_ACKS=2 "$service" quorum-large-turnover cancel "$CONFIG" "$GENERATION" "$REVISION"
```

## Sweep one stopped large owner

Follow [large owner volume reuse](LARGE_VOLUME_REUSE.md) after protected
retirement on an active, unmarked v5 shared-large two-ACK catalog. Stop just
the selected owner and confirm its listener is closed. Keep the voters and
both pinned survivors healthy. Use the owner's enrolled port and original
directory, and get the current generation and CONFIG revision after the
stop. Supply one to 16 distinct retired digest and size pairs. Use lowercase
SHA-256 and canonical sizes from 1 through 134,217,728 bytes.

```bash
service=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 "$service" quorum-large-sweep "$CONFIG" "$GENERATION" "$REVISION" "$PORT" "$DIRECTORY" "$HASH" "$SIZE"
```

Sweep holds the owner segment and index exclusively and checks its pin
before recovery. It audits the retained data and requires absent receipts
and repair tickets on both sides of the CONFIG barrier. Success reports
`removed=N trimmed_bytes=B`. A failure may
follow a committed barrier or local removal. Keep the owner stopped until
the command exits, then check current status, pins, receipts and debt
before retrying with a fresh revision.

The first removal commits the sparse large-owner format under the same
member pin. Strictly reopen the same volume with a compatible binary and the
existing large-owner settings. Check retained bytes and wait for complete
capacity and drained repairs before stopping another owner. Interior space
can become reusable while still occupying filesystem blocks.

## Machine-checkable CLI inventory

The checker discovers command names from the service usage text and uses this JSON inventory to validate argument counts and listed fixture evidence. It independently recognizes the listed bare maintenance and quorum verbs, so their stale examples still fail after both the usage clause and inventory entry disappear. `minArgs` and `maxArgs` count tokens following `forge-service`. A `null` maximum means the command accepts a variable-length tail. For bounded repeated arguments, `minArgs` includes the first group and `argGroupSize` is the number of tokens per group. For discrete arities, `argCounts` lists the allowed totals in ascending order.

```json maintenance-cli-inventory
{
  "usageSource": "native/service/src/main.rs",
  "forms": [
    { "id": "owner", "usage": "DIR PORT", "default": true, "prefix": [], "minArgs": 2, "maxArgs": 2, "evidence": [{ "file": "native/service/tests/reconcile_contract.rs", "text": "self.root.owner(&dir, port)" }] },
    { "id": "economics-compare", "usage": "economics compare BASELINE CANDIDATE [--json|--html]", "prefix": ["economics", "compare"], "minArgs": 4, "maxArgs": 5, "evidence": [{"file": "native/service/tests/economics_cli.rs", "text": "fn offline_economics_reports_matched_windows_and_refuses_runtime_settings()"}] },
    { "id": "economics", "usage": "economics PATH [--json|--html]", "prefix": ["economics"], "minArgs": 2, "maxArgs": 3, "evidence": [{"file": "native/service/tests/economics_cli.rs", "text": "fn offline_economics_reports_matched_windows_and_refuses_runtime_settings()"}] },
    { "id": "explain-output", "usage": "explain --output SHA256 SIZE BEFORE.json AFTER.json", "prefix": ["explain", "--output"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "native/service/tests/explain_build.rs", "text": "fn explain_output_accepts_exact_digest_and_redacts_local_names()" }] },
    { "id": "explain-weighted", "usage": "explain --weighted REFERENCE.json CANDIDATE.json", "prefix": ["explain", "--weighted"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/service/tests/explain_build.rs", "text": "fn explain_weighted_reports_reference_time_without_candidate_timing()" }] },
    { "id": "explain-weighted-compare", "usage": "explain --weighted-compare REFERENCE.json BASELINE.json CANDIDATE.json [--html]", "prefix": ["explain", "--weighted-compare"], "minArgs": 5, "maxArgs": 6, "evidence": [{ "file": "native/service/tests/explain_build.rs", "text": "fn explain_weighted_compare_uses_one_reference_and_three_logs()" }] },
    { "id": "explain", "usage": "explain BEFORE.json AFTER.json", "prefix": ["explain"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/service/tests/explain_build.rs", "text": "fn explain_requires_exactly_two_paths_and_prints_usage()" }] },
    { "id": "team-copy-capture", "usage": "team-copy capture SOURCE NEW_COPY", "prefix": ["team-copy", "capture"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/service/tests/team_copy.rs", "text": "command(\"capture\", &source" }] },
    { "id": "team-copy-verify", "usage": "team-copy verify SOURCE EXPECTED", "prefix": ["team-copy", "verify"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/service/tests/team_copy.rs", "text": "command(\"verify\", &snapshot" }] },
    { "id": "team-copy-restore", "usage": "team-copy restore SOURCE EXPECTED NEW_ROOT", "prefix": ["team-copy", "restore"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/team_copy.rs", "text": "command(\"restore\", &snapshot" }] },
    { "id": "frontend", "usage": "frontend OWNER_PORT PORT", "prefix": ["frontend"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/service/tests/ram_admission.rs", "text": "command.args([\"frontend\", &port.to_string(), \"0\"])" }] },
    { "id": "cluster", "usage": "cluster ACTION_DIR PORT P1,P2,P3 ...", "prefix": ["cluster"], "minArgs": 4, "maxArgs": null, "evidence": [{ "file": "native/service/examples/forge-verify/operator/health.rs", "text": ".arg(\"cluster\")" }] },
    { "id": "disposable-init", "usage": "disposable-init ACTION_DIR OWNER_PORT...", "prefix": ["disposable-init"], "minArgs": 3, "maxArgs": 10, "argCounts": [3, 4, 6, 10], "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-router", "usage": "disposable-router ACTION_DIR PORT", "prefix": ["disposable-router"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-capacity", "usage": "disposable-capacity ACTION_DIR [--require-writable]", "prefix": ["disposable-capacity"], "minArgs": 2, "maxArgs": 3, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-replace", "usage": "disposable-replace ACTION_DIR GENERATION ROSTER_SHA256 SLOT OLD_PIN NEW_PIN", "prefix": ["disposable-replace"], "minArgs": 7, "maxArgs": 7, "evidence": [{ "file": "native/service/tests/disposable_replace_cli.rs", "text": "fn disposable_replace_rejects_noncanonical_arguments_before_open()" }] },
    { "id": "disposable-layout", "usage": "disposable-layout FILE CAS_MEMBERS ACTION_MEMBERS", "prefix": ["disposable-layout"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-large-layout", "usage": "disposable-large-layout FILE CAS_MEMBERS ACTION_MEMBERS", "prefix": ["disposable-large-layout"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-turnover-layout", "usage": "disposable-turnover-layout FILE CAS_MEMBERS ACTION_MEMBERS", "prefix": ["disposable-turnover-layout"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-owner", "usage": "disposable-owner DIR PORT MAX_BYTES MAX_OBJECTS MAX_PARTS", "prefix": ["disposable-owner"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-bind", "usage": "disposable-bind FILE PORT ACTION_DIR", "prefix": ["disposable-bind"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-actions", "usage": "disposable-actions FILE PORT ACTION_DIR", "prefix": ["disposable-actions"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-edge", "usage": "disposable-edge FILE PORT [--spool DIR]", "prefix": ["disposable-edge"], "minArgs": 3, "maxArgs": 5, "argCounts": [3, 5], "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-edge-capacity", "usage": "disposable-edge-capacity FILE [--require-writable]", "prefix": ["disposable-edge-capacity"], "minArgs": 2, "maxArgs": 3, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_cli_checks_exact_usage_and_roster_arity()" }] },
    { "id": "disposable-live-init-rolling", "usage": "disposable-live-init FILE ROOT --rolling COUNT", "prefix": ["disposable-live-init"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_rolling_checks_cli_and_fenced_receipts()" }] },
    { "id": "disposable-live-init-fleet", "usage": "disposable-live-init FILE ROOT --fleet COUNT", "prefix": ["disposable-live-init"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_fleet_checks_flags_and_receipt_counts()" }] },
    { "id": "disposable-live-init", "usage": "disposable-live-init FILE ROOT", "prefix": ["disposable-live-init"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_growth_checks_exact_cli_and_guide_aliases()" }] },
    { "id": "disposable-live-id", "usage": "disposable-live-id FILE ROOT", "prefix": ["disposable-live-id"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/service/tests/disposable_edges/fleet_refusals.rs", "text": "fleet_recovers_root_id_without_mutating_enrollment" }] },
    { "id": "disposable-live-bind", "usage": "disposable-live-bind FILE ROOT ROOT_IDS", "prefix": ["disposable-live-bind"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_fleet_checks_flags_and_receipt_counts()" }] },
    { "id": "disposable-live-edge", "usage": "disposable-live-edge FILE ROOT PORT [--fleet FLEET_SHA256] [--spool DIR]", "prefix": ["disposable-live-edge"], "minArgs": 4, "maxArgs": 8, "argCounts": [4, 6, 8], "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_live_edge_checks_spool_and_fleet_options()" }] },
    { "id": "disposable-live-replace", "usage": "disposable-live-replace FILE ROOT HEAD SLOT OLD_PIN PORT=PIN REPORT...", "prefix": ["disposable-live-replace"], "minArgs": 9, "maxArgs": 16, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_rolling_checks_cli_and_fenced_receipts()" }] },
    { "id": "disposable-live-prepare-rolling", "usage": "disposable-live-prepare FILE ROOT HEAD ADDITIONS REPORT...", "prefix": ["disposable-live-prepare"], "minArgs": 7, "maxArgs": 14, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_rolling_checks_cli_and_fenced_receipts()" }] },
    { "id": "disposable-live-prepare", "usage": "disposable-live-prepare FILE ROOT PORT=PIN[,PORT=PIN...]", "prefix": ["disposable-live-prepare"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_growth_checks_exact_cli_and_guide_aliases()" }] },
    { "id": "disposable-live-activate-fleet", "usage": "disposable-live-activate FILE ROOT STAGE_SHA256 RECEIPT...", "prefix": ["disposable-live-activate"], "minArgs": 6, "maxArgs": 12, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_fleet_checks_flags_and_receipt_counts()" }] },
    { "id": "disposable-live-activate", "usage": "disposable-live-activate FILE ROOT STAGE_SHA256", "prefix": ["disposable-live-activate"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_growth_checks_exact_cli_and_guide_aliases()" }] },
    { "id": "disposable-live-verify", "usage": "disposable-live-verify FILE ROOT STAGE_SHA256 RECEIPT...", "prefix": ["disposable-live-verify"], "minArgs": 6, "maxArgs": 12, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_fleet_checks_flags_and_receipt_counts()" }] },
    { "id": "disposable-live-status", "usage": "disposable-live-status FILE ROOT [--roster]", "prefix": ["disposable-live-status"], "minArgs": 3, "maxArgs": 4, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_growth_checks_exact_cli_and_guide_aliases()" }] },
    { "id": "disposable-live-check-destinations", "usage": "disposable-live-check-destinations FILE ROOT HEAD ADDITIONS", "prefix": ["disposable-live-check-destinations"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_rolling_checks_cli_and_fenced_receipts()" }] },
    { "id": "disposable-live-forecast", "usage": "disposable-live-forecast FILE HEAD WIDTHS ROOT ROOT [ROOT ...]", "prefix": ["disposable-live-forecast"], "minArgs": 6, "maxArgs": 12, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_rolling_checks_cli_and_fenced_receipts()" }] },
    { "id": "disposable-live-capacity-page", "usage": "disposable-live-capacity FILE ROOT --page HEAD START_SLOT", "prefix": ["disposable-live-capacity"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_growth_checks_exact_cli_and_guide_aliases()" }] },
    { "id": "disposable-live-capacity", "usage": "disposable-live-capacity FILE ROOT [--require-writable]", "prefix": ["disposable-live-capacity"], "minArgs": 3, "maxArgs": 4, "evidence": [{ "file": "native/examples/repo-checks/maintenance.rs", "text": "fn disposable_growth_checks_exact_cli_and_guide_aliases()" }] },
    { "id": "cluster-health", "usage": "cluster-health ACTION_DIR", "prefix": ["cluster-health"], "minArgs": 2, "maxArgs": 2, "evidence": [{ "file": "native/service/examples/forge-verify/operator/health.rs", "text": "command(\"cluster-health\", code)" }] },
    { "id": "cluster-capacity", "usage": "cluster-capacity ACTION_DIR", "prefix": ["cluster-capacity"], "minArgs": 2, "maxArgs": 2, "evidence": [{ "file": "native/service/tests/support/capacity_report.rs", "text": ".arg(\"cluster-capacity\")" }] },
    { "id": "repair-status", "usage": "repair-status ACTION_DIR", "prefix": ["repair-status"], "minArgs": 2, "maxArgs": 2, "evidence": [{ "file": "native/service/tests/repair_contracts/cli.rs", "text": ".arg(\"repair-status\")" }] },
    { "id": "inspect-cluster", "usage": "inspect-cluster ACTION_DIR", "prefix": ["inspect-cluster"], "minArgs": 2, "maxArgs": 2, "evidence": [{ "file": "native/service/tests/cluster_contract/growth.rs", "text": ".arg(\"inspect-cluster\").arg(&self.actions)" }] },
    { "id": "plan-growth", "usage": "plan-growth ACTION_DIR WEIGHT", "prefix": ["plan-growth"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/service/tests/cluster_contract/growth.rs", "text": ".arg(\"plan-growth\").arg(&self.actions).arg(\"2\")" }] },
    { "id": "estimate-growth", "usage": "estimate-growth ACTION_DIR WEIGHT GROUP MAX_ROWS CURSOR", "prefix": ["estimate-growth"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "native/service/tests/owner_capacity/estimate.rs", "text": ".arg(\"estimate-growth\")" }] },
    { "id": "replacement-preflight", "usage": "replacement-preflight ACTION_DIR AUTHORITY_PORT GENERATION MISSING_PORT MAX_ROWS CURSOR", "prefix": ["replacement-preflight"], "minArgs": 7, "maxArgs": 7, "evidence": [{ "file": "native/service/tests/owner_capacity/replacement.rs", "text": ".arg(\"replacement-preflight\")" }] },
    { "id": "prefill", "usage": "prefill ACTION_DIR WEIGHT P1,P2,P3 MAX_OBJECTS NEW1 NEW2 NEW3", "prefix": ["prefill"], "minArgs": 8, "maxArgs": 8, "evidence": [{ "file": "native/service/tests/cluster_contract/growth.rs", "text": "self.transfer(\"prefill\", 2)" }] },
    { "id": "cluster-live-edge", "usage": "cluster-live-edge ACTION_DIR PORT AUTHORITY_PORT", "prefix": ["cluster-live-edge"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/service/tests/live_growth/follow.rs", "text": "cluster-live-edge" }] },
    { "id": "quorum-init-striped", "usage": "quorum-init-striped CONFIG E1,E2,E3 P1,P2,P3 ...", "prefix": ["quorum-init-striped"], "minArgs": 4, "maxArgs": null, "evidence": [{ "file": "native/service/tests/quorum_striped/receipts.rs", "text": "service(\"quorum-init-striped\", \"3\")" }] },
    { "id": "quorum-init", "usage": "quorum-init CONFIG E1,E2,E3 P1,P2,P3 ...", "prefix": ["quorum-init"], "minArgs": 4, "maxArgs": null, "evidence": [{ "file": "native/service/examples/quorum-drill/drill.rs", "text": "init_args(config: &Path, clients: [u16; 3], owners: [u16; 3])" }] },
    { "id": "quorum-router", "usage": "quorum-router CONFIG PORT", "prefix": ["quorum-router"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/service/examples/quorum-drill/drill.rs", "text": "router_args(config: &Path, port: u16)" }] },
    { "id": "quorum-pool", "usage": "quorum-pool CONFIG PORT", "prefix": ["quorum-pool"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/service/tests/quorum_pool.rs", "text": "service(\"quorum-pool\")" }] },
    { "id": "quorum-status", "usage": "quorum-status CONFIG", "prefix": ["quorum-status"], "minArgs": 2, "maxArgs": 2, "evidence": [{ "file": "test/guest/quorum-growth/abort.sh", "text": "quorum-status \"$config\"" }] },
    { "id": "quorum-capacity", "usage": "quorum-capacity CONFIG", "prefix": ["quorum-capacity"], "minArgs": 2, "maxArgs": 2, "evidence": [{ "file": "native/service/tests/catalog_presence/capacity_smoke.rs", "text": ".arg(\"quorum-capacity\")" }] },
    { "id": "quorum-summary", "usage": "quorum-summary CONFIG", "prefix": ["quorum-summary"], "minArgs": 2, "maxArgs": 2, "evidence": [{ "file": "native/service/src/main.rs", "text": "if cmd == \"quorum-summary\"" }] },
    { "id": "quorum-replace", "usage": "quorum-replace CONFIG GENERATION PORT OLD_PIN NEW_PIN", "prefix": ["quorum-replace"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "native/service/src/main.rs", "text": "if cmd == \"quorum-replace\"" }] },
    { "id": "quorum-rebuild", "usage": "quorum-rebuild CONFIG GENERATION PORT NEW_PIN WORKER_REVISION", "prefix": ["quorum-rebuild"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "native/service/src/main.rs", "text": "if cmd == \"quorum-rebuild\"" }] },
    { "id": "quorum-reclaim", "usage": "quorum-reclaim preview/apply CONFIG GENERATION SOURCE_PORT SOURCE_PIN MAX_VICTIMS MAX_PAGES CURSOR OWNER_DIR", "prefix": ["quorum-reclaim"], "minArgs": 10, "maxArgs": 10, "evidence": [{ "file": "native/service/src/main.rs", "text": "if cmd == \"quorum-reclaim\"" }] },
    { "id": "quorum-turnover-enable", "usage": "quorum-turnover enable/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...]", "prefix": ["quorum-turnover", "enable"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/quorum_pool/turnover.rs", "text": "success(&mut turnover(&config, \"enable\", 1, base));" }] },
    { "id": "quorum-turnover-protect", "usage": "quorum-turnover protect CONFIG GENERATION REVISION", "prefix": ["quorum-turnover", "protect"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/quorum_pool/retire_action/protected.rs", "text": "success(&mut turnover(config, \"protect\", &before))" }] },
    { "id": "quorum-turnover-candidates", "usage": "quorum-turnover candidates CONFIG LIMIT", "prefix": ["quorum-turnover", "candidates"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/service/src/frontend/cluster/catalog/inventory/candidates.rs", "text": "fn full_table_excludes_decoded_tree_closure_and_returns_only_the_requested_rows()" }] },
    { "id": "quorum-turnover-plan", "usage": "quorum-turnover plan CONFIG LIMIT", "prefix": ["quorum-turnover", "plan"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/service/src/frontend/cluster/catalog/inventory/candidates.rs", "text": "fn pressure_plan_preserves_preview_and_counts_rows_and_digests_separately()" }] },
    { "id": "quorum-turnover-mark", "usage": "quorum-turnover enable/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...]", "prefix": ["quorum-turnover", "mark"], "minArgs": 8, "maxArgs": 53, "argGroupSize": 3, "evidence": [{ "file": "native/service/tests/quorum_pool/turnover.rs", "text": "success(&mut mark(&config, 1, enabled, &target, original_created));" }] },
    { "id": "quorum-turnover-cancel", "usage": "quorum-turnover enable/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...]", "prefix": ["quorum-turnover", "cancel"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/quorum_pool/turnover.rs", "text": "success(&mut turnover(&config, \"cancel\", 1, marked_again));" }] },
    { "id": "quorum-turnover-retire", "usage": "quorum-turnover enable/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...]", "prefix": ["quorum-turnover", "retire"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/quorum_pool/turnover.rs", "text": "success(&mut turnover(&config, \"retire\", 1, marked));" }] },
    { "id": "quorum-large-turnover-protect", "usage": "quorum-large-turnover protect/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...]", "prefix": ["quorum-large-turnover", "protect"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/quorum_pool/large_turnover.rs", "text": "run(&mut mutation(&config, \"protect\", base), START)?" }] },
    { "id": "quorum-large-turnover-candidates", "usage": "quorum-large-turnover candidates/plan CONFIG LIMIT", "prefix": ["quorum-large-turnover", "candidates"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/service/tests/quorum_pool/large_turnover_fences.rs", "text": "let candidates = report(turnover(TURNOVER, \"candidates\", config).arg(\"16\"));" }] },
    { "id": "quorum-large-turnover-plan", "usage": "quorum-large-turnover candidates/plan CONFIG LIMIT", "prefix": ["quorum-large-turnover", "plan"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/service/tests/quorum_pool/large_turnover.rs", "text": "let plan = report(turnover(&config, \"plan\").arg(\"4\"))?;" }] },
    { "id": "quorum-large-turnover-mark", "usage": "quorum-large-turnover protect/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...]", "prefix": ["quorum-large-turnover", "mark"], "minArgs": 8, "maxArgs": 53, "argGroupSize": 3, "evidence": [{ "file": "native/service/tests/quorum_pool/large_turnover.rs", "text": "mark(&config, cancelled, orphan_row)?;" }] },
    { "id": "quorum-large-turnover-cancel", "usage": "quorum-large-turnover protect/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...]", "prefix": ["quorum-large-turnover", "cancel"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/quorum_pool/large_turnover.rs", "text": "run(&mut mutation(&config, \"cancel\", marked_live), START)?" }] },
    { "id": "quorum-large-turnover-retire", "usage": "quorum-large-turnover protect/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...]", "prefix": ["quorum-large-turnover", "retire"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/quorum_pool/large_turnover.rs", "text": "run(&mut mutation(&config, \"retire\", marked), RETIRE_LIMIT)?" }] },
    { "id": "quorum-sweep", "usage": "quorum-sweep CONFIG GENERATION REVISION PORT DIRECTORY HASH SIZE ...", "prefix": ["quorum-sweep"], "minArgs": 8, "maxArgs": 38, "argGroupSize": 2, "evidence": [{ "file": "native/service/tests/quorum_pool/retired_disk.rs", "text": "success(&mut sweep(config, before_sweep, port, &dir, &[&retired]));" }] },
    { "id": "quorum-large-sweep", "usage": "quorum-large-sweep CONFIG GENERATION REVISION PORT DIRECTORY HASH SIZE ...", "prefix": ["quorum-large-sweep"], "minArgs": 8, "maxArgs": 38, "argGroupSize": 2, "evidence": [{ "file": "native/service/tests/quorum_pool/large_turnover/sweep.rs", "text": "operator(\"quorum-large-sweep\")" }] },
    {"id": "pod-cycle-direct-authorize", "usage": "pod-cycle-direct-authorize CONTROL MEDIA POD_UID", "prefix": ["pod-cycle-direct-authorize"], "minArgs": 4, "maxArgs": 4, "evidence": [{"file": "native/service/tests/cycle_owner.rs", "text": "\"authorize\" => cmd.arg(\"pod-cycle-direct-authorize\")"}]},
    {"id": "pod-cycle-direct-init", "usage": "pod-cycle-direct-init CONTROL MEDIA POD_UID", "prefix": ["pod-cycle-direct-init"], "minArgs": 4, "maxArgs": 4, "evidence": [{"file": "native/service/tests/cycle_owner.rs", "text": "\"init\" => cmd.arg(\"pod-cycle-direct-init\")"}]},
    {"id": "pod-cycle-direct-owner", "usage": "pod-cycle-direct-owner CONTROL MEDIA POD_UID PORT [--consume-authorized]", "prefix": ["pod-cycle-direct-owner"], "minArgs": 5, "maxArgs": 6, "evidence": [{"file": "native/service/tests/cycle_owner.rs", "text": "\"owner\" => cmd.arg(\"pod-cycle-direct-owner\")"}]},
    { "id": "pod-cycle-init", "usage": "pod-cycle-init ROOT POD_UID", "prefix": ["pod-cycle-init"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/service/tests/cycle_owner.rs", "text": ".arg(\"pod-cycle-init\")" }] },
    { "id": "pod-cycle-owner", "usage": "pod-cycle-owner ROOT POD_UID PIN PORT", "prefix": ["pod-cycle-owner"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/cycle_owner.rs", "text": ".arg(\"pod-cycle-owner\")" }] },
    { "id": "prepare-member", "usage": "prepare-member [--large|--disposable|--large-cycle] DIR", "prefix": ["prepare-member"], "minArgs": 2, "maxArgs": 3, "evidence": [{ "file": "native/service/src/main.rs", "text": "return prepare_member::run(dir)" }] },
    { "id": "quorum-inventory", "usage": "quorum-inventory CONFIG KIND LIMIT CURSOR", "prefix": ["quorum-inventory"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/catalog_presence/inventory_smoke.rs", "text": ".arg(\"quorum-inventory\")" }] },
    { "id": "quorum-retire-action", "usage": "quorum-retire-action CONFIG HASH SIZE REVISION", "prefix": ["quorum-retire-action"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/quorum_pool/retire_action.rs", "text": "service(\"quorum-retire-action\")" }] },
    { "id": "quorum-action-pressure-preview", "usage": "quorum-action-pressure preview/once/watch CONFIG GENERATION PLACEMENT_REVISION", "prefix": ["quorum-action-pressure", "preview"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/quorum_pool/large_action_pressure.rs", "text": "pressure(&config, revision, \"preview\", \"candidate\", FIRST_HIGH)?" }] },
    { "id": "quorum-action-pressure-once", "usage": "quorum-action-pressure preview/once/watch CONFIG GENERATION PLACEMENT_REVISION", "prefix": ["quorum-action-pressure", "once"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/quorum_pool/large_action_pressure.rs", "text": "pressure(&config, revision, \"once\", \"retired\", LIMIT)?" }] },
    { "id": "quorum-action-pressure-watch", "usage": "quorum-action-pressure preview/once/watch CONFIG GENERATION PLACEMENT_REVISION", "prefix": ["quorum-action-pressure", "watch"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/src/frontend/cluster/catalog/pressure/tests.rs", "text": "for mode in [\"preview\", \"once\", \"watch\"]" }] },
    { "id": "quorum-prepare", "usage": "quorum-prepare CONFIG GENERATION WEIGHT P1,P2,P3", "prefix": ["quorum-prepare"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "test/guest/quorum-growth/abort.sh", "text": "quorum-prepare \"$config\" 1 1 \"$target_triple\"" }] },
    { "id": "quorum-grow", "usage": "quorum-grow CONFIG GENERATION WEIGHT P1,P2,P3", "prefix": ["quorum-grow"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "test/guest/quorum-growth/run.sh", "text": "quorum-grow \"$config\" 1 1 \"$target_triple\"" }] },
    { "id": "quorum-abort", "usage": "quorum-abort CONFIG GENERATION WEIGHT P1,P2,P3 REVISION", "prefix": ["quorum-abort"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "test/guest/quorum-growth/abort.sh", "text": "quorum-abort \"$config\" 1 1 \"$target_triple\"" }] },
    { "id": "quorum-resume", "usage": "quorum-resume CONFIG GENERATION WEIGHT P1,P2,P3 WORKER_REVISION", "prefix": ["quorum-resume"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "test/guest/quorum-growth/run.sh", "text": "quorum-resume \"$config\" 1 1 \"$target_triple\" \"$first_worker\"" }] },
    { "id": "local-cluster", "usage": "local-cluster DIR PORT OWNER_PORT1 OWNER_PORT2 OWNER_PORT3", "prefix": ["local-cluster"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "native/service/tests/local_cluster.rs", "text": ".arg(\"local-cluster\")" }] },
    { "id": "cluster-current", "usage": "cluster-current ACTION_DIR PORT", "prefix": ["cluster-current"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/service/tests/strict_reopen.rs", "text": "cluster-current" }] },
    { "id": "grow-live", "usage": "grow-live ACTION_DIR GENERATION WEIGHT P1,P2,P3", "prefix": ["grow-live"], "minArgs": 5, "maxArgs": 5, "evidence": [{ "file": "native/service/tests/live_growth.rs", "text": "grow-live" }] },
    { "id": "growth", "usage": "grow/finish-growth ACTION_DIR WEIGHT P1,P2,P3 OLD_DIRS... NEW1 NEW2 NEW3", "prefix": ["grow"], "aliases": ["finish-growth"], "minArgs": 10, "maxArgs": null, "evidence": [{ "file": "native/service/tests/cluster_contract/growth.rs", "text": "let operation = if prefilled { \"finish-growth\" } else { \"grow\" };" }] },
    { "id": "scrub", "usage": "scrub ACTION_DIR GENERATION GROUP MAX_ROWS CURSOR", "prefix": ["scrub"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "native/service/tests/scrub_contract.rs", "text": "cli.scrub(1, 0, 128, \"start\")" }] },
    { "id": "reconcile", "usage": "reconcile ACTION_DIR GENERATION GROUP MAX_ROWS CURSOR", "prefix": ["reconcile"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "native/service/tests/reconcile_contract/cli.rs", "text": ".arg(\"reconcile\")" }] },
    { "id": "reclaim", "usage": "reclaim preview/apply ACTION_DIR GENERATION SOURCE_PORT MAX_VICTIMS CURSOR OWNER_DIRS...", "prefix": ["reclaim"], "modes": ["preview", "apply"], "minArgs": 13, "maxArgs": null, "evidence": [{ "file": "native/service/tests/reclaim_lifecycle/fixture.rs", "text": "\"reclaim\"" }] },
    { "id": "reclaim-batch", "usage": "reclaim-batch preview/apply ACTION_DIR GENERATION SOURCE_PORT MAX_VICTIMS MAX_PAGES CURSOR OWNER_DIRS...", "prefix": ["reclaim-batch"], "modes": ["preview", "apply"], "minArgs": 14, "maxArgs": null, "evidence": [{ "file": "native/service/tests/reclaim_lifecycle/fixture.rs", "text": "\"reclaim-batch\"" }] },
    { "id": "enroll", "usage": "enroll ACTION_DIR", "prefix": ["enroll"], "minArgs": 2, "maxArgs": 2, "evidence": [{ "file": "native/service/tests/cluster_contract/startup.rs", "text": "output(command(&root).arg(\"enroll\").arg(&actions))" }] },
    { "id": "rebuild", "usage": "rebuild ACTION_DIR PORT SOURCE_A SOURCE_B EMPTY_DIR", "prefix": ["rebuild"], "minArgs": 6, "maxArgs": 6, "evidence": [{ "file": "native/service/tests/cluster_contract/mirrors.rs", "text": ".arg(\"rebuild\")" }] },
    { "id": "repair", "usage": "repair ACTION_DIR SHA256 SIZE", "prefix": ["repair"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/service/tests/cluster_contract/mirrors.rs", "text": ".arg(\"repair\")" }] },
    { "id": "check", "usage": "check", "prefix": ["check"], "minArgs": 1, "maxArgs": 1, "evidence": [] },
    { "id": "maintenance-preview", "usage": "maintenance preview DIR SHA256", "prefix": ["maintenance", "preview"], "minArgs": 4, "maxArgs": 4, "evidence": [] },
    { "id": "maintenance-evict", "usage": "maintenance evict DIR SHA256", "prefix": ["maintenance", "evict"], "minArgs": 4, "maxArgs": 4, "evidence": [{ "file": "native/service/tests/reclaim_lifecycle/single.rs", "text": "f.maintenance(\"evict\", 8)" }] },
    { "id": "maintenance-trim", "usage": "maintenance trim DIR", "prefix": ["maintenance", "trim"], "minArgs": 3, "maxArgs": 3, "evidence": [{ "file": "native/service/tests/cluster_pressure/scenario.rs", "text": "&[\"maintenance\", \"trim\"]" }] },
    { "id": "maintenance-compact", "usage": "maintenance compact DIR", "prefix": ["maintenance", "compact"], "minArgs": 3, "maxArgs": 3, "evidence": [] }
  ]
}
```

## Check the documented contract

Run the static checks from the repository root on macOS or Linux with the locked dependencies cached:

```sh
cargo run --offline --locked --manifest-path native/Cargo.toml --no-default-features --example repo-checks
```

It checks active operator guides, including [live growth](LIVE_GROWTH.md),
[local cluster startup and restart](LOCAL_CLUSTER.md),
[quorum pool startup](QUORUM_POOL.md), and
[shared-catalog owner replacement](QUORUM_REPLACE.md). The inventory defines valid command
forms, aliases, and modes. Historical verification transcripts and decision
records are excluded. The checker includes offline fault cases for stale
forms, missing or extra arguments, broken local paths, and accepted
placeholders.
