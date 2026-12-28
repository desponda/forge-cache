# Native service configuration

This reference covers environment variables read by the native Rust service and its maintenance commands in this tree. Unset values use the defaults shown. Numeric values are unsigned decimal integers unless a smaller accepted range is shown. Invalid values fail startup or command execution. The gRPC service and optional HTTP listeners bind to loopback.

[Static cluster edges](EDGE.md#static-edges) serve CAS directly from pinned owners. They accept the router read fallback, parallel and inventory settings. They require three acknowledgements by default. For two acknowledgements set both `FORGE_MIRROR_ACKS=2` and `FORGE_EDGE_REPAIR=1` on the edge and its authority. Store quotas apply at the owners and action authority only.

## Disposable cache

Use the [disposable cache guide](DISPOSABLE_CACHE.md) for an opt-in,
single-authority cache on trusted loopback. Start the prepared standard
owners before enrollment.

- `disposable-init ACTION_DIR OWNER_PORT...` takes a fresh empty action
  directory and exactly 1, 2, 4 or 8 owner ports, each a separate nonzero
  decimal argument. Keep the enrolled order and pinned owner identities.
- `disposable-router ACTION_DIR PORT` opens that authority. Pass `0` to let
  the OS choose a listener port. The router can start with an enrolled
  owner absent. Blob size is limited to 16 MiB.
- `disposable-capacity ACTION_DIR [--require-writable]` requires the router to be stopped. It
  checks the authority receipt and samples the pinned owners. Missing
  samples leave aggregate capacity unknown. The optional flag makes the
  same observation fail if any pinned owner is absent or write-fenced.
- `disposable-replace ACTION_DIR GENERATION ROSTER_SHA256 SLOT OLD_PIN NEW_PIN`
  changes one identity at its original address. Stop the router, fence the
  old owner and follow the [replacement procedure](DISPOSABLE_CACHE.md#replace-a-lost-owner).
  The roster digest covers the whole file, including its final newline.

Leave `FORGE_` variables unset for initialization and maintenance.
The serving router accepts `FORGE_DIRECTORY_OUTPUTS`, `FORGE_LOCAL_VERIFY`
and `FORGE_DISPOSABLE_HANDOFF` (each `0` or `1`, defaulting to `0`),
plus the three [RAM read settings](ROUTER_RAM.md#disposable-one-copy-router-and-edge).
[Enable verification on the owners first](DISPOSABLE_CACHE.md#avoid-fetching-outputs-twice-on-a-hit).
Local verification applies to file proofs during action lookup. The
[download window](DISPOSABLE_CACHE.md#keep-outputs-for-immediate-download)
needs verified bytes on the first reservation for a file. Owners retain
their own standard configuration.

The mapped one-copy profile adds `disposable-layout FILE CAS_MEMBERS
ACTION_MEMBERS`, `disposable-bind FILE PORT ACTION_DIR`,
`disposable-actions FILE PORT ACTION_DIR [--turnover MAX_ACTIONS MAX_BYTES]`
and `disposable-edge FILE PORT [--spool DIR]`.
For [fixed-roster large outputs](DISPOSABLE_LARGE.md), enroll the dedicated
stores with `disposable-large-layout FILE CAS_MEMBERS ACTION_MEMBERS`.
Each large edge requires `--spool DIR` with its own canonical absolute path
to an empty private directory. The standard layout rejects `--spool`.
Create the file as `layout` or with a `.layout` suffix outside the store
directories. This keeps publication clear of reserved storage filenames.
The layout lists are ordered comma-separated `PORT=LOWERCASE_SHA256`
members. Only `disposable-edge` accepts the directory-output, local
verification and RAM read settings. Enable local verification on every
CAS owner first. Action stores do not verify file contents.
Standard and large layouts accept `FORGE_DISPOSABLE_HANDOFF=1`.
Each edge has its own RAM read budget.

On standard, large, turnover and cycle layouts, starting an action shard with
`--turnover MAX_ACTIONS MAX_BYTES` opts it into pressure-based retirement of
action records. Use decimal integers without leading zeroes, from 1 through
65,536 records and 1 through 1,073,741,824 bytes. The shard refuses to start if
either limit is below its existing usage. Supply the option again on restart.

A successful private fetch of a saved action record gives it one volatile
second chance. After a restart the shard starts cold in key order. Under
pressure, an admission examines at most 64 records and can retire at most
16 verified victims. The shard prefers cold rows. If this plan needs
more victims, it retries with the largest records in the same prefix.
Equal sizes favor cold records and then queue order. The incoming key
is never a victim. Turnover removes action records only. Their CAS
payloads remain subject to the existing CAS policy.

`disposable-edge-capacity FILE [--require-writable]` reads the same layout
without opening an action store or stopping the edges. It reports pinned
CAS owner capacity only, using `forge-disposable-capacity-v1`. Enable
`FORGE_PREFILL_SOURCE=1` on standard owners or `FORGE_LARGE_INVENTORY=1`
on dedicated large owners for capacity sampling. Turnover owners expose
typed capacity directly without exposing inventory pages. Large layout enrollment
and serving work without inventory. Run the inspection with all
`FORGE_*` variables unset. Missing samples leave aggregate capacity
unknown. The optional flag prints the same report and exits nonzero if
a CAS owner cannot be sampled or is write-fenced.

For [live CAS expansion](DISPOSABLE_GROWTH.md), use a private local
Linux state directory shared by every edge in the group, or use fleet
roots as described below. Both root modes support standard and large
layouts and preserve the original map and action shards. Leave
`FORGE_*` settings unset on control commands. On `disposable-live-edge`,
directory outputs, local verification and the three
[RAM read settings](ROUTER_RAM.md#disposable-one-copy-router-and-edge)
apply to either layout. Enable Verify on every CAS owner that can supply
historical outputs before enabling it on an edge. Both live layouts can
enable the action handoff. Start each added standard CAS owner with
`FORGE_PREFILL_SOURCE=1` for pinned capacity checks at prepare and
activation. Start dedicated large CAS owners, including additions, with
`FORGE_LARGE_BLOBS=1` and `FORGE_LARGE_INVENTORY=1` for large live growth.

Start an edge with
`disposable-live-edge FILE ROOT PORT [--fleet FLEET_SHA256] [--spool DIR]`.
Supply `--fleet` for a bound fleet root and `--spool` for a large layout.
Each large edge needs its own existing, empty, private spool directory at
a canonical absolute path. Standard layouts reject `--spool`. When both
flags are needed, place `--fleet FLEET_SHA256` first.


### Live disposable edge fleet

On trusted Linux, use 2–8 independent local state roots with the same
immutable map. Initialize each fresh root with
`disposable-live-init FILE ROOT --fleet COUNT`, using the same count on
every root. Save the lowercase root ID printed by each initializer. Recover
the same ID from a surviving root before or after binding with the read-only
`disposable-live-id FILE ROOT` command.
Bind every root with `disposable-live-bind FILE ROOT ROOT_IDS` and the
same comma-separated set of distinct root IDs, including its own. Order
is immaterial. Every bind prints the same fleet digest. Binding the
same set again is safe. The membership is fixed after binding.

After binding all roots, start or restart each edge with
`disposable-live-edge FILE ROOT PORT --fleet FLEET_SHA256`, using the
original map, durable root and expected fleet digest. For a large
layout, append `--spool DIR` as described above. Prepare the same ordered
additions on every root. The prepare and status reports include
`root_id` and `fleet_sha256`. Save complete stdout reports and transfer
them between roots through a trusted operator path.

Activate each root with
`disposable-live-activate FILE ROOT STAGE_SHA256 RECEIPT...`, supplying
one file per enrolled root in any order. Each file must describe the
same prepared or active stage. If activation was interrupted, inspect
status on every root and use existing active reports together with the
remaining prepared reports. Preserve each original root. Once all
roots are active, supply one active report from each root to
`disposable-live-verify FILE ROOT STAGE_SHA256 RECEIPT...`. Both commands
report the local active state. Verification leaves it unchanged.

### Mixed-size cycle CAS owners

`FORGE_LARGE_CYCLE_PIN` is unset by default. Set it to the nonzero
lowercase 64-hex pin printed by `prepare-member --large-cycle DIR`
to start the dedicated Linux owner with `forge-service DIR PORT`.
This role requires explicit, matching positive `FORGE_MAX_BYTES`,
`FORGE_MAX_OBJECTS` and `FORGE_MAX_PARTS` on prepare and serve. See the
[cycle owner guide](DISPOSABLE_CYCLE.md) for serving options and deployment.
The separate Linux Pod startup commands take the same quotas and an
explicit Pod UID. Serving takes the enrolled pin as an argument.

### Fixed turnover CAS owners

On trusted Linux loopback, prepare each dedicated CAS store with
`prepare-member --disposable DIR` in an existing empty private directory.
Record the member pin it prints. The dedicated index is
`index.disposable.v1.redb`. Start that prepared store with
`disposable-owner DIR PORT MAX_BYTES MAX_OBJECTS MAX_PARTS`. Unset all
`FORGE_*` settings for preparation and owner startup. The owner uses
second-chance retention and accepts the inclusive ranges below.

| Argument | Accepted range |
| --- | ---: |
| `MAX_BYTES` | 1–1099511627776 bytes |
| `MAX_OBJECTS` | 1–65536 objects |
| `MAX_PARTS` | 1–262144 parts |

Enroll these pinned CAS owners with
`disposable-turnover-layout FILE CAS_MEMBERS ACTION_MEMBERS`. The
dedicated owner format serves CAS only. Use separate standard action
stores with the existing `disposable-bind` and `disposable-actions`
commands. Start a fixed edge with `disposable-edge FILE PORT` or use
[rolling enrollment](DISPOSABLE_CACHE.md#grow-or-replace-turnover-owners-while-serving).
Turnover edges leave owner-local verification, RAM reads and the download window off.
The limit is 16 MiB per blob. Turnover edges reject `--spool` and
`FORGE_DISPOSABLE_HANDOFF=1`. Both capacity commands require the exact typed pin.
Turnover owners do not serve inventory pages.

### Rolling CAS slots

Use `disposable-live-init FILE ROOT --rolling COUNT` with a standard,
large or turnover layout and fresh roots for [one-slot replacements](OWNER_ROTATION.md).
Bind and start as for the fixed fleet. For a large layout, append
`--spool DIR` after `--fleet FLEET_SHA256` on each edge and use dedicated
large owners with inventory enabled for new slots. Status includes a
generation, current and parent head digests, proposal root,
change and phase. Status includes `cas` through eight slots and `cas_count`
above eight. For rolling roots, `disposable-live-status FILE ROOT --roster`
shows `roster.cas` in slot order without owner probes. Keep this diagnostic
separate from receipts. The head is the same for the prepared and active forms
of one generation.

To replace a permanently fenced slot, start a new empty pinned store. Run
`disposable-live-replace FILE ROOT HEAD SLOT OLD_PIN PORT=PIN REPORT...`
on the lowest root ID first with the current active head and reports from
all roots. Every follower adds the leader's prepared report last.
For each [addition](OWNER_ROTATION.md#add-capacity) run
`disposable-live-prepare FILE ROOT HEAD ADDITIONS REPORT...` in the same
order. Rolling fleets can grow repeatedly up to 1,024 CAS slots, at most eight per step. Upgrade
all participants before a second addition or crossing eight slots. Activate and verify
with the **new** head and exact reports for that head. See the [fenced completion rules](OWNER_ROTATION.md#if-the-selected-candidate-is-lost)
if a selected replacement disappears.

## Quorum lab

See the [native CLI guide](CLI.md#shared-catalogs-for-large-files) for exact
initialization and serving examples for the shared large-file profile.

- `quorum-init CONFIG E1,E2,E3 P1,P2,P3 ...` enrolls three local etcd voter
  client ports and one, two, four or eight ordered groups of three standard
  storage owners. Pass each triple as one comma-separated argument with
  decimal port numbers from `1` to `65535`, without hosts, schemes or spaces.
  Every listed port refers to `127.0.0.1`. All voter and owner ports must be
  distinct. Start all three voters in the same etcd cluster and all owners
  before enrolling. Initialization verifies the voter identities and records
  a distinct persisted identity for each owner. Successful initialization
  exits without a listener or stdout output.
- `quorum-init-striped CONFIG E1,E2,E3 P1,P2,P3 ...` enrolls the same
  standard owners using a fresh [striped catalog](CLI.md#spread-receipt-writes-across-eight-counters).
  It accepts the same voter and group arguments and acknowledgement
  policies. It creates a separate immutable format for the bootstrap
  and the receipt counters. Every reader and writer needs to support that
  format. Success prints nothing and exits without opening a listener.
- `quorum-init-large CONFIG E1,E2,E3 P1,P2,P3 ...` initializes the separate
  large-object profile. Start three voters and either one or two groups
  of three dedicated large owners first. Set `FORGE_MIRROR_ACKS=2` for this
  command; all listed ports must be distinct. It verifies the large owner
  profile before writing the bootstrap file and exits without a listener or
  stdout output. The profile is immutable; standard and large owners or
  bootstrap files cannot be mixed. A [live append](QUORUM_GROWTH.md#large-quorum-append)
  can add a dedicated triple. [Owner replacement](QUORUM_REPLACE.md#replace-a-large-owner)
  requires binaries that support large v2 routes.
- `quorum-router CONFIG PORT` serves the catalog's current placement using the
  original bootstrap file. A large catalog also requires
  `FORGE_MIRROR_ACKS=2` and `FORGE_CLUSTER_SPOOL_DIR` to name this router's
  dedicated scratch directory. Standard quorum routers reject the scratch
  setting; large routers refuse to start without it.
  `PORT` is a decimal port from `0` to `65535`. Use `0` for an OS-selected
  port. The actual port must be separate from all configured voters and
  owners. After validating the file, contacting the pinned metadata quorum
  and checking the catalog configuration, the router prints one gRPC address
  line, `127.0.0.1:<bound-port>`, with no HTTP listener. That line confirms
  router startup. Owner identities are checked on routed requests, so startup
  alone does not establish that the owner triple is available.
- [`quorum-pool CONFIG PORT`](QUORUM_POOL.md) starts two Linux quorum routers
  on one IPv4 loopback listener. Use the original bootstrap file and set
  `FORGE_MIRROR_ACKS` explicitly to its enrolled value. Only a local standard
  single-counter pool can use `3`. All other pools require `2`. Choose a nonzero
  port distinct from all owner and voter ports. For a large catalog, set
  `FORGE_CLUSTER_SPOOL_DIR` to a dedicated scratch parent with distinct
  private `worker-0` and `worker-1` directories. The pool leases one to
  each worker. Standard catalogs reject
  the scratch setting. The supervisor prints a single gRPC address after both
  workers are ready. A surviving worker accepts new connections on that
  address during replacement. RPCs on a failed worker can fail, and the
  supervisor never replays writes.
- `quorum-action-pressure preview CONFIG GENERATION PLACEMENT_REVISION`,
  `quorum-action-pressure once CONFIG GENERATION PLACEMENT_REVISION` and
  `quorum-action-pressure watch CONFIG GENERATION PLACEMENT_REVISION`
  require `FORGE_MIRROR_ACKS=2` and an active shared large catalog. Pass the
  original bootstrap file and the exact generation and placement revision
  from `quorum-status`. Preview reads action quota usage without writing.
  See the [action pressure procedure](LARGE_ACTION_PRESSURE.md) before
  retiring action rows.

`CONFIG` names a regular file in an existing directory. Initialization
commits or verifies the catalog configuration before creating and syncing
the local file. It refuses to replace an existing entry, including a partial
file or symlink. A failed file creation or sync can leave committed metadata
or a partial file. Startup refuses missing, nonregular, malformed or
catalog-mismatched files, unavailable metadata, and occupied or overlapping
listener ports. These refusals exit with code 1, a diagnostic on stderr and no
listener address on stdout. If `CONFIG` is missing, the router leaves it
absent. Only the explicit initialization command can create it. The quorum
command names are reserved at the command position. Use an explicit path
such as `./quorum-router` for an owner directory named after a command.

`FORGE_MIRROR_ACKS` accepts `2` or `3` for quorum commands. The default is
`3` except that a pool requires an explicit value. `quorum-init`,
`quorum-init-striped` or `quorum-init-large` records the choice in the immutable
bootstrap file and catalog. Match it on every router and operator invocation,
including status, prepare, grow, resume and abort. Enable `2` explicitly from the first init
against an empty catalog. Use a separate bootstrap file and empty catalog
namespace to choose a different policy. Keep the original file with the
catalog on restart and recovery.

For standard catalogs, enable `FORGE_LOCAL_VERIFY=1` on the standard
loopback `quorum-router` or `quorum-pool` only after enabling it on
**all** enrolled and pending owners. It is independent of the flag
on `quorum-grow` and `quorum-resume`. Those copy workers, including
their `guest-` forms in a `guest-lab` build, need all three destination
owners enabled and still require three verified destination copies.
Standard `quorum-replace` and `quorum-rebuild` also accept it. Other
quorum commands, including guest routers, accept unset or `0`.
The setting is per process. Either acknowledgement policy can use it where
the role supports that policy. Replacement requires two acknowledgements.
[Serving rollout](QUORUM.md#verify-files-without-downloading-them) ·
[Copy worker rollout](QUORUM.md#verify-on-the-destination-owners)

For shared large catalogs, enable `FORGE_LOCAL_VERIFY=1` on every dedicated
large owner before setting it on `quorum-router` or `quorum-pool`. Enable
the verifier on proposed owners before append or replacement as well.
Serving startup checks each reachable pinned owner's capability and requires
a valid empty-blob `ContentVerifier/Verify` reply. At most one owner in the
installed roster may be disconnected. A wrong pin, missing verifier or
malformed reply from a responding owner refuses startup. The serving opt-in
uses fresh full-byte verification for `GetActionResult` file proofs at
the owner. Tree descriptors and actual downloads still transfer bytes.
Publication, append and rebuild keep their streamed checks.
Leave `FORGE_LOCAL_VERIFY` unset or `0` on large coordinators and guest
roles. To return to streamed lookup, disable it on consumers before
disabling the owner verifier.

### Use owner checks for large repair tickets

On a local loopback `quorum-router` or `quorum-pool` serving a shared
large catalog with `FORGE_MIRROR_ACKS=2`, set
`FORGE_LARGE_REPAIR_VERIFY=1` to enable owner-local checks in the ordinary
durable repair worker for blobs larger than 16 MiB. Enable
`FORGE_LOCAL_VERIFY=1` on every owner before enabling it on that serving
process. Local loopback serving roles accept `0` to keep their default
repair policy, including on standard catalogs. Leave the setting unset
on other commands and guest dispatch. Disable this option before
turning off `FORGE_LOCAL_VERIFY` there.

The worker still reads and verifies the full source blob into a sealed
spool and uploads all bytes to each replica that needs them. After the
source is sealed, the other owner checks and post-write proof use the
pinned owners' local verification. Malformed or ambiguous proof leaves
the ticket pending. Ordinary CAS operations, publication, growth,
rebuild and repairs through 16 MiB retain their existing checks.

The local large-object profile has a separate opt-in. Set
`FORGE_LOCAL_VERIFY=1` with `FORGE_LARGE_BLOBS=1` on every large owner first.
Then set it on the explicit large `cluster` authority with
`FORGE_CLUSTER_SPOOL_DIR`. The authority checks `ContentVerifier/Verify`
once per responding pinned owner at startup and append. Each fresh
`GetActionResult` verifies file dependencies at their pinned owners, including
directory leaves and files through 16 MiB. Tree descriptors are still fetched
as bytes for traversal. It does not replace ByteStream payloads, publication
checks, growth or repair work, and does not use presence or RAM as proof. It
remains disabled by default. See the
[large-router rollout](LARGE_ROUTER.md#opt-in-to-action-dependency-verification).

Unset the following variables for quorum commands. Any presence,
including a disabled or empty value, causes refusal. Set `FORGE_CLUSTER_SPOOL_DIR` only for
the local large authority, its supervised launcher or the large catalog's
routers, pools and copy workers (`quorum-grow` and `quorum-resume`).

- `FORGE_RETENTION`, `FORGE_TRACK_OWNERS`, `FORGE_SHARE_READS`, `FORGE_REUSE_GAPS` and `FORGE_PREFILL_SOURCE`
- `FORGE_MIN_FREE_BYTES`, `FORGE_REQUIRE_EXISTING_STORE` and `FORGE_LARGE_BLOBS`
- `FORGE_EDGE_REPAIR`, `FORGE_CLUSTER_PARALLEL` and `FORGE_CLUSTER_READ_FALLBACK`

The voters own their metadata volumes and each standard owner opens its own
CAS volume. A quorum router uses the configuration file and remote owners
without opening a local action or payload store. Set `FORGE_MAX_BYTES`,
`FORGE_MAX_OBJECTS` and `FORGE_MAX_PARTS` on owners as needed. Those settings
do not tune the catalog, which has fixed limits of 65,536 blob receipts,
16,384 action results, 1 MiB per action result and 64 MiB of action payload
bytes in total. Keep owner strict-reopen settings in the owner environment.
`CONFIG` is specific to the quorum commands. The local `cluster`,
`cluster-current`, edge, growth and repair commands use a separate local
`ACTION_DIR` layout. Keep these formats separate. See
[shared metadata](QUORUM.md) for the visibility contract and fault drills.

Among quorum commands, the serving `quorum-router` and `quorum-pool` accept
`FORGE_INVENTORY_PORT`. Unset it for non-serving commands, even when the
intended value is `0`. A standalone router accepts
ports `0`–`65535` and binds only IPv4 loopback. Use a port distinct from
the gRPC listener, voter endpoints and committed or pending owner ports.
The default starts no metrics listener. When set, the startup line
appends `inventory=127.0.0.1:PORT` and enables
[`GET /metrics`](QUORUM.md#loopback-router-metrics).

The pool accepts `FORGE_INVENTORY_PORT=0` for independent ephemeral loopback
metrics listeners, reported on stderr at each worker's readiness. Its RAM
settings (`FORGE_FRONTEND_RAM_BYTES`, `FORGE_FRONTEND_RAM_ADMISSION` and
`FORGE_FRONTEND_RAM_COALESCE`) apply per worker. Budget twice the configured
cache capacity across the pool, plus both workers' transport and metadata
costs. The pool also accepts `FORGE_LOCAL_VERIFY=0` or `1` and
`FORGE_NEAR_OWNER_IDS`. Shared large pools may additionally set
`FORGE_LARGE_ACTION_ACKS` to `2` or `3`. Keep
owner-only settings out of the supervisor environment.

### Quorum two-copy repair

On an active placement with `FORGE_MIRROR_ACKS=2`, a nonempty CAS write can
complete with one owner unavailable in its assigned triple. It requires two
pinned owner acknowledgements and an etcd transaction that makes the blob
receipt visible and records the repair obligation. Acknowledged work remains
in the shared catalog when routers stop. Running routers scan fixed-size
pages and retire a ticket only after verifying all three pinned copies and
matching the ticket and placement revisions. Use `quorum-status CONFIG` to
read the shared queue count. Local action-store and edge repair controls
apply to their own authority.

The catalog supports at most 4,096 outstanding tickets, keyed by digest and
size. Another degraded write to an already queued object renews its ticket
without increasing the count. A new ticket at the limit returns
`RESOURCE_EXHAUSTED` with `catalog repair backlog full`. Restore the missing
owners with their original stores and ports and allow a matching two-copy
router to drain the queue. A failed or ambiguous metadata response requires
checking the catalog before relying on the write outcome.

The two-copy bootstrap uses `forge-catalog-config-2a`, and the strict
bootstrap uses `forge-catalog-config-v1`. Use binaries that understand the
chosen format. A mismatched invocation reports
`FORGE_MIRROR_ACKS must match the immutable catalog configuration`. A parsed
acknowledgement count other than `2` or `3` reports
`quorum routers require two or three mirror acknowledgements` on a standalone
router. A missing or invalid pool value reports
`quorum-pool requires explicit FORGE_MIRROR_ACKS=2 or 3`.

### Online quorum growth

Keep the immutable `CONFIG` file and the three pinned catalog voters, and
use matching growth-capable binaries for every router and coordinator before
preparing an append. The catalog holds the authoritative current placement
and any pending destination. Once a prepare writes a route record, the
catalog needs a reader that supports that format, including after abort.
Never replace the bootstrap file with catalog route bytes or mix fixed-only
routers with growth-capable routers in the same catalog.

An append adds one ordered triple at a time, up to eight groups. Pass the
current positive `GENERATION`, `WEIGHT` from `1` to `256`, and three distinct
nonzero destination ports that do not overlap the voters or current owners.
Use `quorum-prepare CONFIG GENERATION WEIGHT P1,P2,P3` to record the append
or `quorum-grow CONFIG GENERATION WEIGHT P1,P2,P3` to record it and run the
copy. Prepare verifies the storage identities. In the two-copy profile, a new
prepare and the first prepare performed by `quorum-grow` require a zero
repair count in the same catalog transaction that records the pending
placement. If the operation reports an unconfirmed transition, check
`quorum-status CONFIG` for the actual placement and repair count before
retrying the same append.

For a large catalog, `quorum-grow` and `quorum-resume` also need
`FORGE_CLUSTER_SPOOL_DIR` for a separate, existing empty canonical directory
used by the coordinator. Keep it separate from every router spool. A copy
worker uses one bounded file up to 128 MiB. `quorum-prepare` and
`quorum-abort` do not use coordinator scratch. See [CLI validation order](CLI.md#coordinator-scratch-for-large-append-and-rebuild)
for role gates and diagnostics.

Reads use the current placement during copying. Both profiles require three
acknowledgements per triple while a prepare is pending. A moving write
needs all three destination acknowledgements before all three current
acknowledgements. A stationary write needs all three current
acknowledgements. Cutover or abort restores the bootstrapped policy on the
active placement.

[`quorum-health CONFIG`](QUORUM_HEALTH.md) checks the pinned identities
of all active and pending owners. Use the enrolled acknowledgement policy.
The command reports probe results only if the catalog placement revision
stays fixed. A partial fleet produces a report and a nonzero exit. Use
an external deadline for blocked filesystems or stalled report consumers.

[`quorum-capacity CONFIG`](QUORUM_CAPACITY.md) samples catalog quotas and
the pinned owners' independent capacity on the same placement. Use the
enrolled acknowledgement policy. Standard owners need
`FORGE_PREFILL_SOURCE=1`; large owners instead need their large inventory
profile (`FORGE_LARGE_BLOBS=1` and `FORGE_LARGE_INVENTORY=1`). Do not set
`FORGE_PREFILL_SOURCE` on large owners.
[`quorum-summary CONFIG`](QUORUM_CAPACITY.md#read-the-summary) displays the
same observation as human-readable text. An incomplete sample prints the
available observations and exits 1. A complete sample can report zero
headroom and exits 0. Use `quorum-capacity` for JSON.
For a permanently lost volume, use the affected owner's `expected_member`
from the capacity report, including a report with a failed probe for that
owner.

`quorum-status CONFIG` prints one JSON object. `state` is `active` or
`copying` for ordinary placement and append operations, and `rebuilding`
while a replaced slot is being verified. It reports the current
`generation`, ordered `groups`, catalog
`revision`, `aborts`, and the catalog counts `objects` and `actions`.
`acks` is the bootstrapped policy and `repairs` is the outstanding ticket
count. A strict catalog reports zero repairs.
`destination` and `weight` are null without a prepare. During rebuild,
`rebuilding_slot` gives the zero-based slot in the flattened ordered groups.
`worker_revision` is null when there is no claim for the current transition.
Use status to resolve uncertain outcomes before retrying. Use owner readback
to verify physical copies.

For takeover, stop the previous worker and prevent its supervisor from
restarting it. Read status again and pass its exact `worker_revision` to
`quorum-resume CONFIG GENERATION WEIGHT P1,P2,P3 WORKER_REVISION`. For
cancellation, pass the matching prepare's configuration `revision` to
`quorum-abort CONFIG GENERATION WEIGHT P1,P2,P3 REVISION`. Both require a
positive signed 64-bit revision and reject stale values. Abort can clear a
prepare with the destination offline if the
metadata quorum remains available. It leaves the current placement active
and can leave copied bytes at the destination. Follow the
[quorum growth procedure](QUORUM_GROWTH.md) to verify recovery.

### Shared-catalog owner replacement

On Linux, [replace one permanently lost owner volume](QUORUM_REPLACE.md)
using the original `CONFIG` and explicit `FORGE_MIRROR_ACKS=2`. Keep both
pinned survivors running. The installed standard procedure provisions a
fresh candidate first, then starts it in strict mode on the original port.
For a [large candidate](QUORUM_REPLACE.md#replace-a-large-owner), start
an empty dedicated owner with `FORGE_LARGE_BLOBS=1` and
`FORGE_LARGE_INVENTORY=1`. Strictly reopen that same volume if it stops
after provisioning. The large coordinator needs its own lease via
`FORGE_CLUSTER_SPOOL_DIR` and requires `FORGE_LOCAL_VERIFY` unset or `0`.
Keep scratch unset for standard recovery. Scope owner flags to the owner.

- `quorum-replace CONFIG GENERATION PORT OLD_PIN NEW_PIN` takes the
  pre-change generation and installs the new pin before rebuilding.
- `quorum-rebuild CONFIG GENERATION PORT NEW_PIN WORKER_REVISION` resumes
  at the installed generation. Stop any previous worker before passing
  its exact current worker revision. Pass `0` only if status has no claim.

Pins are 64 lowercase hexadecimal digits. The placement groups and weights
stay fixed, and outstanding repair tickets remain durable. Before large
replacement, require large v2 route readers on all routers, pool workers
and operator processes. The first replacement records the new identity
in the catalog without rewriting the bootstrap.

After a committed append, [reclaim historical copies](QUORUM_RECLAIM.md)
on one stopped standard owner with `quorum-reclaim`. Both modes require
an active two-copy catalog, a matching pin and source access. Verify the
current group directly and return the source before stopping a peer.

## Installed team profile selection

`FORGE_TEAM_PROFILE` is read by the Bash source installer and the kit's
first bootstrap. It is outside the Rust environment inventory below.
Unset or empty at the installer means standard for a fresh installation,
or read the recorded profile when reopening. The explicit values are
`standard` and `large`. On an existing installation, `start`, `status`
and `summary` refuse a valid value that differs from the recorded profile.
`stop` remains available with either valid value or no setting, including
after incomplete provisioning. See the
[installed launch and restart procedure](TEAM_CACHE.md#install-the-large-profile).

The large kit starts owners with `FORGE_LARGE_BLOBS=1`,
`FORGE_LARGE_INVENTORY=1` and `FORGE_REQUIRE_EXISTING_STORE=1`. It uses
`quorum-init-large` at enrollment, then sets `FORGE_MIRROR_ACKS=2` and
`FORGE_CLUSTER_SPOOL_DIR` for the pool. The kit supplies these settings
per role from a clean environment. Keep them out of the provisioning
environment.

The Linux provisioning command `prepare-member --large DIR` requires
all `FORGE_*` settings unset. Give it an existing empty private directory
owned by the service user, with a real final path component. It writes
the dedicated large pair and prints the 64-digit lowercase member pin.
It rejects any existing or partial pair. Strict owner startup reopens
the prepared store. The standard `prepare-member DIR` form is unchanged.

## Offline team copies

The [copy procedure](TEAM_RESTORE.md) uses the standard installed Linux team
profile on stopped volumes. Capture, verification and restore inspect
the files directly without launching a role. Paths are absolute.
Preserve the returned digest outside the copied tree.

## Storage owner and router action store

The owner opens its local CAS store. A cluster router opens a local action store and uses the three quotas below. Offline owner and cluster maintenance use the same quotas when opening stores. A frontend has no local store and rejects these quota variables if set.

| Variable | Default | Accepted values | Scope and restrictions |
| --- | --- | --- | --- |
| `FORGE_MAX_BYTES` | 1 GiB (`1073741824`) | Unsigned byte count | Owner store or router action store. Includes segment length and live action bytes. Frontend rejects it. |
| `FORGE_MAX_OBJECTS` | `65536` | Unsigned count | Owner store or router action store. Counts each stored CAS object and action result. Frontend rejects it. |
| `FORGE_MAX_PARTS` | `262144` | Unsigned count | Owner store or router action store. Counts every manifest reference, including repeats, and one part per action result. Frontend rejects it. Keep at or below `262144` when using bounded offline reclaim or ownership tracking. |
| `FORGE_MIN_FREE_BYTES` | `0` (disabled) | Unsigned byte count | Storage owner only. Samples free space for foreground writes and refuses if it cannot measure the available bytes. The dedicated large profile also charges staged uploads. Frontend and cluster router reject it. |
| `FORGE_DISPOSABLE_HANDOFF` | Unset (`0`) | `0` or `1` | Can be enabled on `disposable-router` and `disposable-edge` or `disposable-live-edge`. A hit retains up to 32 digests and 16 MiB for five seconds from publication. Each process holds at most 256 reservations and 64 MiB of buffered payload. A [large edge](DISPOSABLE_LARGE.md#keep-a-large-output-for-immediate-download) can also retain one payload up to 128 MiB within its existing scratch budget. Closures that cannot fit miss. Turnover layouts refuse enablement. |
| `FORGE_DIRECTORY_OUTPUTS` | Unset (`0`) | `0` or `1` | Enables new Tree action records at the writing owner or action authority. Upgrade all writers, readers and offline tools before enabling. Existing directory actions remain readable when disabled. The first directory record changes storage compatibility. |
| `FORGE_LOCAL_CREATE_NEW` | `0` | `0` or `1` | Supervised local cluster. Claim a fresh private directory after all ports are reserved. Mutually exclusive with strict reopen. |
| `FORGE_REQUIRE_EXISTING_STORE` | Unset (`0`) | `0` or `1` | Serving owner and cluster authority. `1` requires the regular file pair for the selected profile. A non-retaining owner requires its persisted member ID. An authority requires the committed layout, membership and a matching receipt in the action index. |

Keep configured quotas at their original values when reopening an existing store. Lowering them below charged usage can prevent it from opening.

The Helm chart sets `FORGE_REQUIRE_EXISTING_STORE=1` on the owner when
`storage.requireExistingStore` is enabled. Use an image with native
strict-open support. Set the variable only for an owner or authority
serving an initialized store. The frontend rejects it whenever present.
A cluster edge holds a placement lock and uses the authority's action
store remotely, so leave the variable unset on edges. See
[volume recovery](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store)
for mount, identity and data checks.

`FORGE_MIN_FREE_BYTES` requires sampled availability to cover the floor and the estimated write. On a large owner the scratch check also charges the new declared upload length and outstanding unwritten scratch bytes from other staged uploads. Store admission checks space again for missing chunks while scratch is live. These are advisory checks. The Helm chart's `storage.minFreeMiB` sets this variable in MiB when positive. Its separate `storage.reserveMiB` is a render-time gap between `cache.maxMiB` and the generated persistent volume claim. With an externally supplied claim, measure capacity and filesystem overhead directly.

## Owner-only settings

| Variable | Default | Accepted values | Scope and restrictions |
| --- | --- | --- | --- |
| `FORGE_INVENTORY_PORT` | Unset (listener disabled) | Port `0`–`65535`. `0` asks the OS for a port. | Storage owner, local cluster router or serving quorum router. A pool accepts only port `0`, independently for each worker. Binds loopback HTTP. Owners expose dashboard and inventory APIs. Routers expose mirror counters at `/metrics`. Local authorities can also opt into the router dashboard. Frontends and non-serving quorum commands reject it. |
| `FORGE_TRACK_OWNERS` | `0` | `0` or `1` | Standard owner only. `1` requires `FORGE_INVENTORY_PORT` and enables the full startup ownership audit. Frontend and cluster router reject it. |
| `FORGE_CHUNK_MAPPING` | Unset (`0`) | `0` or `1` | Dedicated [direct mapping owner](CHUNK_MAPPING.md) only. `1` enables REAPI 2.13 `GetChunkMapping` and `RegisterChunkMapping`. Use a fresh mapping volume and retain this flag on strict reopen and [offline maintenance](CHUNK_MAPPING.md#recover-space-after-an-interrupted-upload). Disable directory outputs, retention, tracking, large blobs, prefill and local replica verification. Mapping owners cannot enroll in a cluster. |
| `FORGE_LARGE_BLOBS` | Unset (`0`) | `0` or `1` | Dedicated Linux owner serving direct clients or a [large-object authority](LARGE_ROUTER.md). `1` selects the [128 MiB ByteStream profile](LARGE_OBJECTS.md) and `index.large.v1.redb`. Requires retention, owner tracking and prefill source off. A dedicated large owner may set `FORGE_LOCAL_VERIFY=1` to serve owner checks for an explicit local large authority or a shared large quorum router or pool. It remains off by default. Guest owners reject enablement. Frontends, cluster routers and edges reject the variable whenever present. |
| `FORGE_LARGE_INVENTORY` | Unset (`0`) | `0` or `1` | Dedicated large owner only. `1` requires `FORGE_LARGE_BLOBS=1` and enables the profile-marked, read-only inventory RPC. Enable it on all source and destination owners for live growth. Frontends, cluster and quorum routers, and edges reject the variable whenever present. |
| `FORGE_OWNER_STARTUP_PHASES` | `0` | `0` or `1` | Direct owner only. Emit a single [phase timing record](RESTART_COST.md) to stderr before serving. |
| `FORGE_RETENTION` | Unset (`off`) | `off`, `fifo`, `second-chance` | Standard owner only. FIFO or second chance enables startup ownership validation and bounded automatic CAS eviction. Frontend and cluster router reject it, including `off`. |
| `FORGE_PREFILL_SOURCE` | `0` | `0` or `1` | Standard owner only. Set `1` on independently managed owners for pinned inventory and capacity probes over the owner's gRPC port, including inventory for live growth. It is invalid with retention enabled. Frontend and cluster router reject it. |
| `FORGE_REUSE_GAPS` | `0` | `0` or `1` | Dedicated standard CAS owner only. Use `1` with strict reopen and prefill on an enrolled owner to [reuse audited interior space](QUORUM_RECLAIM.md#use-interior-space). Requires no local actions, unpublished tail, retention, ownership tracking flag, directory outputs or replacement mode. |

Setting only owner `FORGE_INVENTORY_PORT` enables basic occupancy inventory. `FORGE_TRACK_OWNERS=1` adds audited ownership data and action dependency inspection. The dashboard contains artifact and ownership metadata; expose it only through a trusted local tunnel.

The dedicated large profile uses `payload.v1.seg` with
`index.large.v1.redb`. Set `FORGE_LARGE_BLOBS=1` again on strict reopen.
A clean open skips the full payload audit. If an unpublished suffix is
present, the owner can remove it on exclusive open after verifying the
committed CAS prefix. Standard offline trim and the stock Helm reopen
check expect the standard index. See the
[large-owner recovery procedure](LARGE_OBJECTS.md#recover-a-stopped-owner).
Enable `FORGE_LARGE_INVENTORY=1` on each large owner used by the
[large cluster dashboard](LARGE_CLUSTER.md#inspect-large-cas-metadata).
The standard prefill inventory RPC contract keeps its 16 MiB object limit.

## Frontend and router read-cache settings

Each serving cluster router, including edges and quorum routers, can have one
[verified RAM cache](ROUTER_RAM.md). Leave RAM unset to require a backend
read after every owner eviction. Quorum initialization and maintenance commands
reject the three RAM settings, even when set to zero.

| Variable | Default | Accepted values | Scope and restrictions |
| --- | --- | --- | --- |
| `FORGE_FRONTEND_RAM_BYTES` | `0` (disabled) | `0`–`268435456` bytes | Single-upstream frontends, [serving routers and disposable edges](ROUTER_RAM.md). Storage owners ignore this setting. Bounds the optional volatile read cache. It does not change owner storage quotas or durability. |
| `FORGE_FRONTEND_RAM_ADMISSION` | `first-hit` | `first-hit`, `second-hit` | Single-upstream frontends, [serving routers and disposable edges](ROUTER_RAM.md). Storage owners ignore this setting. Selects admission for the optional RAM cache. The value is validated even when the byte budget is zero. |
| `FORGE_FRONTEND_RAM_COALESCE` | `0` | `0` or `1` | Single-upstream frontends, serving routers and disposable edges. Enables [overlapping whole ByteStream reads](RAM_COALESCING.md) with a positive RAM budget. The value is validated even when the byte budget is zero. |
| `FORGE_FRONTEND_METRICS_PORT` | Unset (disabled) | Port `0`–`65535`; `0` asks the OS for a port | Single-upstream frontend only. Binds loopback HTTP metrics at `/metrics` on a port distinct from the owner. Routers reject this setting. Replicated routers use `FORGE_INVENTORY_PORT`. One-copy routers and edges have no metrics listener. |
| `FORGE_SHARE_READS` | `0` | `0` or `1` | Frontend only. Enables sharing concurrent singleton batch reads before owner dispatch. Cluster router rejects it; the storage owner does not use it. |

The frontend rejects `FORGE_REUSE_GAPS`, `FORGE_INVENTORY_PORT`, `FORGE_PREFILL_SOURCE`, `FORGE_TRACK_OWNERS`, `FORGE_RETENTION`, `FORGE_MAX_BYTES`, `FORGE_MAX_PARTS`, `FORGE_MAX_OBJECTS`, `FORGE_MIN_FREE_BYTES`, `FORGE_REQUIRE_EXISTING_STORE`, `FORGE_LARGE_BLOBS`, `FORGE_LARGE_INVENTORY` and `FORGE_CLUSTER_SPOOL_DIR` whenever present. Keep storage and frontend settings in separate process environments.

## Cluster router and maintenance command

| Variable | Default | Accepted values | Scope and restrictions |
| --- | --- | --- | --- |
| `FORGE_LARGE_ACTION_ACKS` | Unset (3) | `2` or `3` | Shared large local quorum router or pool with `FORGE_MIRROR_ACKS=2`. [One unavailable owner](LARGE_TEAM.md#opt-in-to-action-publication-with-one-owner-unavailable) may be omitted on file-only updates after two complete proofs and durable repair. All other roles reject the setting. |
| `FORGE_NEAR_OWNER_IDS` | Unset (regular rotation) | 1–24 comma-separated, distinct, nonzero owner IDs, each 64 lowercase hex digits | Local `quorum-router` and `quorum-pool` only. [Prefer nearby copies](QUORUM.md#prefer-reads-near-a-router) among equally healthy owners. Unmatched pins have no effect. |
| `FORGE_LOCAL_VERIFY` | `0` | `0` or `1` | Standard owners, local authorities, `disposable-router`, `disposable-edge`, `disposable-live-edge`, dedicated large owners and the explicit large `cluster` authority, and standard or large loopback quorum routers and pools. Shared large serving roles use it for action lookup file proofs and require it for `FORGE_LARGE_REPAIR_VERIFY=1`. Standard quorum grow/resume and replace/rebuild workers also accept it. Large coordinators, guest routers, static and live cluster edges, single-owner frontends, retaining stores and other quorum commands reject enablement. |
| `FORGE_LARGE_REPAIR_VERIFY` | Unset (`0`, streamed checks) | `0` or `1` | Local loopback `quorum-router` and `quorum-pool`. `0` keeps the default repair policy. `1` requires a shared large two-ack catalog and `FORGE_LOCAL_VERIFY=1` on the serving process and its owners. Changes proof for durable repair tickets above 16 MiB after the source is sealed. |
| `FORGE_CLUSTER_SPOOL_DIR` | Unset (standard profile) | Existing absolute scratch directory separate from cache stores and bootstrap | Public use is limited to `cluster`, `local-cluster`, large serving `quorum-router`/`quorum-pool`, and large coordinators `quorum-grow`, `quorum-resume`, `quorum-replace` and `quorum-rebuild`; pool workers receive a private slot directory from the pool. Quorum use requires the immutable large profile. A direct large router requires an empty canonical absolute directory for its exclusive spool lease. A large pool requires a private absolute parent with distinct private `worker-0` and `worker-1` directories and leases one per worker. A large copy worker uses one bounded file up to 128 MiB in its own empty canonical absolute directory. Keep each process's scratch separate from bootstrap, cache stores and other process scratch. Large quorum roles require `FORGE_MIRROR_ACKS=2`; `O_TMPFILE` and read-only reopen through `/proc/self/fd` must work. Standard quorum commands reject the setting. |
| `FORGE_CLUSTER_DASHBOARD` | Unset (`0`, disabled) | `0` or `1` | `1` requires `cluster`, `cluster-current` or `local-cluster`, plus a valid `FORGE_INVENTORY_PORT`. Enables read-only views on that loopback listener. Invalid values are rejected before startup. |
| `FORGE_EDGE_REPAIR` | `0` | `0` or `1` | Enable on both the local authority and edges with `FORGE_MIRROR_ACKS=2` to [record degraded writes](EDGE.md). Ignored by standalone owners and frontends. |
| `FORGE_CLUSTER_PARALLEL` | `0` | `0` or `1` | Cluster only. Allow [one upload wave and one lookup wave with up to two presence or batch read groups](REPLICA_BOUNDS.md) per router. Serial batch updates share the 100 ms unary admission window. |
| `FORGE_CLUSTER_READ_FALLBACK` | `0` | `0` or `1` | Cluster ByteStream reads only. After 200 ms without a first frame, try other replicas before retrying the primary. The large-object authority rejects `1`. |
| `FORGE_MIRROR_ACKS` | `3` (pool requires an explicit value) | `2` or `3` for local authorities including the large profile, `local-cluster`, edges and quorum commands. | Ignored by standalone owners and frontends. For a [local large two-ack authority](LARGE_REPAIR.md), a degraded steady CAS write requires durable repair debt. Local live growth starts with zero debt and temporarily requires three copies on each required triple. Action publication always verifies three copies. The supervised launcher enables single-owner recovery with `2`. Static edges require paired repair support with `2`. Quorum commands must match the immutable enrollment policy. Only standard local single-counter pools can select `3`. Supported quorum appends use three acknowledgements per triple. Large catalogs can add a triple per append, up to eight triples. Owner replacement and rebuild require two acknowledgements and large v2 route support. |
| `FORGE_PREFILL_DEFER` | `0` | `0` or `1` | The prefill command can defer one unavailable source per group per invocation. Review deferred counts and repeat a strict sweep after recovery. |
| `FORGE_PREFILL_MIB_PER_SECOND` | `64` | `1`–`4096` MiB/s | Paces logical transfer bytes for `prefill`, `quorum-grow`, `quorum-resume`, `quorum-replace` and `quorum-rebuild`. `quorum-prepare` also validates it before changing placement. Running owners, frontends and routers do not read it. |
| `FORGE_SCRUB_PARALLEL` | `0` (serial) | `0` or `1` | `scrub` command only. `1` reads one digest across three replicas concurrently when their payload buffers fit within 16 MiB. Larger digests use serial reads. |

The cluster router rejects `FORGE_REUSE_GAPS`, `FORGE_RETENTION`, `FORGE_TRACK_OWNERS`, `FORGE_SHARE_READS`, `FORGE_PREFILL_SOURCE`, `FORGE_MIN_FREE_BYTES`, `FORGE_LARGE_BLOBS` and `FORGE_LARGE_INVENTORY` whenever present. It accepts `FORGE_MAX_*` for its local action store, `FORGE_MIRROR_ACKS` for mirror writes, and `FORGE_INVENTORY_PORT` for mirror metrics.

For independently managed large owners, keep `FORGE_LARGE_BLOBS=1` on
each owner and `FORGE_CLUSTER_SPOOL_DIR` on the authority. Optional large
owner verification requires `FORGE_LOCAL_VERIFY=1` on every owner before the
authority also enables it. Use the full committed list of triples in order and `FORGE_REQUIRE_EXISTING_STORE=1` for strict
reopen of an explicit authority. A three-ack large authority refuses any
pending repair debt. See the [large ActionCache limits and proof
requirements](LARGE_CLUSTER.md#publish-and-read-action-results).
The profile has a separate on-disk placement marker. Keep `cluster-current`,
edges, quorum commands, and ordinary cluster maintenance on their supported
layouts. [Large-router capacity and recovery](LARGE_ROUTER.md) ·
[Large repair cost protocol](LARGE_REPAIR_COST.md)

Set `FORGE_CLUSTER_DASHBOARD=1` to add the cluster contents, RAM, actions and
capacity views at `/`, `/hot`, `/actions` and `/capacity`. Their JSON
paths are `/api/cluster`, `/api/hot`, `/api/actions` and `/api/capacity`.
Enable `FORGE_PREFILL_SOURCE=1` on the owners for pinned inventory and
capacity over existing gRPC connections. Owner HTTP inventory is optional.
Enabling it on an owner supplies indexed chunk byte accounting for that
owner. The router's `FORGE_MAX_*` values apply to its local action store.
Capacity reports actual owner quota and independently sampled file data.
An unavailable owner leaves its copy or capacity status unknown. A reported
copy requires separate payload verification. [Dashboard interpretation](CLUSTER_DASHBOARD.md)

Run `forge-service cluster-capacity ACTION_DIR` from a clean shell to
sample a committed local layout without starting a router or enabling a
dashboard listener. The CLI prints partial observations and exits nonzero when
any owner probe fails. [Capacity diagnostics](CAPACITY.md#committed-local-cluster)

[Live edges](EDGE.md#live-edges) use `cluster-live-edge ACTION_DIR PORT AUTHORITY_PORT`. Match the authority's acknowledgement setting, leave edge repair disabled and keep local verification off on the edge. The authority handles every write, including degraded writes. Use the router read fallback, parallel and inventory settings for direct reads.

Use [live growth](LIVE_GROWTH.md) with pinned inventories on every owner. Both acknowledgement modes support this operation on the local authority. Keep `FORGE_EDGE_REPAIR=0` and exclude static edges for this configuration. The `cluster-current` restart form always requires the existing layout and action store, even if the optional strict startup setting is unset. The offline prefill rate setting does not control the live worker.

### Same-port live mirror replacement

Use one running Linux loopback action authority with a committed standard
placement, externally managed standard owners and `FORGE_MIRROR_ACKS=2`.
After initial enrollment, use `FORGE_REQUIRE_EXISTING_STORE=1` on the
authority and owners.
Use the same replacement-capable build throughout recovery. Keep router RAM
disabled, leave `FORGE_CLUSTER_SPOOL_DIR` unset, disable edge repair and keep
edges out of the procedure. Large-object and quorum profiles are outside
this command's scope. Suspend growth and other placement changes. Enable
`FORGE_PREFILL_SOURCE=1` on both surviving owners and on the candidate.
If the authority uses `FORGE_LOCAL_VERIFY=1`, enable it on the candidate too.
Keep the original owner stopped and prevent its supervisor from reclaiming
the port.

```sh
forge-service inspect-cluster "$ACTION_DIR"
forge-service replacement-preflight "$ACTION_DIR" "$AUTHORITY_PORT" \
  "$GENERATION" "$OWNER_PORT" 128 start
```

Take `GENERATION` and `OWNER_PORT` from the committed placement.
Use the live authority's gRPC port for `AUTHORITY_PORT`. The read-only
[preflight](MAINTENANCE_COMMANDS.md#live-replacement-preflight) checks
the live placement, the two pinned survivor inventories and connection
refusal at the selected port. Use successive `next_cursor` values until
`done`, with 1–128 rows per page. Repeat a failed page with its original
cursor. A changed membership requires a new pass from `start`.
The report describes sampled metadata. Payloads, action dependencies
and destination capacity still require verification.

Prepare a fresh, private directory on the candidate volume. Use a clean
environment with no `FORGE_*` variables. This Linux command provisions a
standard owner without opening a listener. Preserve the returned identity.

```sh
CANDIDATE=$(forge-service prepare-member "$CANDIDATE_DIR") || exit 1
```

A retry on that same unused standard volume returns its existing identity.
See [candidate preparation](REPLACE_LIVE.md#prepare-and-fence-the-same-port-candidate)
for file and ownership requirements. Set `ATTEMPT` to `1` for the first replacement
and increment the last resolved attempt number for each fresh attempt,
up to 4096.
Run all control commands locally as the authority's effective user.
Keep the original generation, attempt, port and candidate unchanged
throughout one attempt.

```sh
forge-service replace-live "$ACTION_DIR" begin "$GENERATION" "$ATTEMPT" "$OWNER_PORT" "$CANDIDATE"
# After begin reports state=masked, start the stopped candidate on the original port.
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 forge-service "$CANDIDATE_DIR" "$OWNER_PORT"
# Run in the control shell after the candidate is ready.
forge-service replace-live "$ACTION_DIR" resume "$GENERATION" "$ATTEMPT" "$OWNER_PORT" "$CANDIDATE"
```

`begin` persists the intent and drains the retiring slot before reporting
`state=masked`. `resume` installs the write bridge, verifies the affected
copies and action dependencies, and reports `state=committed` at generation
`GENERATION + 1` after publication. The listener, owner port order and
bucket map stay the same. Verify acknowledged content through the original
authority and directly on the candidate. A missing control reply leaves the
outcome unknown. An exact `resume` retry can report the committed result.

If the candidate fails before publication, preserve the action and owner
volumes. Strictly reopen the same candidate on the same port and retry
`resume` with the recorded arguments. It rechecks existing copies from the
start of the scan. If the authority must restart, use the same action
directory and listener, `FORGE_MIRROR_ACKS=2`,
`FORGE_REQUIRE_EXISTING_STORE=1` and the original ordered port list. Keep
the durable membership and attempt records intact.

To abandon an uncommitted candidate, keep the original attempt arguments.

```sh
forge-service replace-live "$ACTION_DIR" abort "$GENERATION" "$ATTEMPT" "$OWNER_PORT" "$CANDIDATE"
# After state=abandoned, stop and reap the candidate, then start the original owner.
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 forge-service "$ORIGINAL_DIR" "$OWNER_PORT"
# Run in the control shell after the original owner is ready.
forge-service replace-live "$ACTION_DIR" restore "$GENERATION" "$ATTEMPT" "$OWNER_PORT" "$CANDIDATE"
```

`state=abandoned` leaves the slot masked and keeps its repair obligations.
Restore requires the original pinned owner. Require `state=restored` at
the original generation and verify known content and repair drain.
If the original volume is unavailable, keep the route masked and preserve
the two survivors. A fresh attempt requires resolution of the previous
operation and a new identity. An abandoned attempt currently requires the
original volume for restoration. [Replacement recovery states](decisions/online-replacement-readiness.md)

## Supervised local cluster

On Linux, `forge-service local-cluster DIR PORT OWNER_PORT1 OWNER_PORT2 OWNER_PORT3`
supervises one loopback router and three owners. Use distinct
nonzero ports and a private root directory. Stores are `DIR/actions` and
`DIR/owner-1` through `DIR/owner-3`. Keep the original root and ordered
owner ports on restart. A fresh root must be empty. Existing stores
always reopen strictly and must match the committed membership. An
incomplete set, including empty role directories, requires inspection
through the [volume recovery guide](VOLUME_RECOVERY.md).

The launcher defaults to three acknowledgements. It passes `FORGE_MAX_BYTES`,
`FORGE_MAX_OBJECTS` and `FORGE_MAX_PARTS` to all four roles.
`FORGE_MIN_FREE_BYTES` applies to the owners only, and
`FORGE_INVENTORY_PORT` applies to the router HTTP listener only.
Set `FORGE_REQUIRE_EXISTING_STORE=1` on restarts to refuse an empty
replacement root. Set `FORGE_LOCAL_CREATE_NEW=1` to require atomic creation
of a new private root after port checks. These options are mutually
exclusive. Both default to zero. Only the supervisor consumes the
creation flag. The supervisor also accepts the [router RAM settings](ROUTER_RAM.md)
`FORGE_FRONTEND_RAM_BYTES`, `FORGE_FRONTEND_RAM_ADMISSION` and
`FORGE_FRONTEND_RAM_COALESCE`. They are validated before any store opens
and reach only the router. The default RAM budget is zero. The
[short launcher](FIRST_BUILD.md#use-a-persistent-cache) explicitly sets
32 MiB, second-hit admission and two acknowledgements.

The launcher rejects unlisted Forge settings. By default it starts
standard owners with `FORGE_PREFILL_SOURCE=1` for
pinned inventory. To start dedicated large owners, set
`FORGE_CLUSTER_SPOOL_DIR` outside the root and its role directories.
The launcher passes scratch to the router and enables `FORGE_LARGE_BLOBS=1`
and `FORGE_LARGE_INVENTORY=1` on its owner children. Set none of the
three owner flags in the launcher environment. The action store still
uses the standard index. Use the same profile on strict reopen.
Set `FORGE_CLUSTER_DASHBOARD=1` with `FORGE_INVENTORY_PORT` to enable
the browser UI on the router's HTTP listener. Port `0` selects a free
loopback port. Readiness prints the router address and, when enabled,
the HTTP address after all four gRPC listeners start. SIGTERM or SIGINT
drains the router before stopping the owners. See the
[foreground launcher guide](LOCAL_CLUSTER.md) for startup and live
expansion with externally managed owners.

With `FORGE_MIRROR_ACKS=3` or the default, an unexpected supervised child
exit stops the group. Set `FORGE_MIRROR_ACKS=2` on the launcher to opt in
to recovery from one supervised owner exit after readiness. The router
requires two owner acknowledgements and durable repair debt before
acknowledging a degraded CAS write. The launcher uses a bounded retry
delay and permits one automatic restart attempt per owner per 60
seconds. A strict reopen requires the original address and storage file
identities. Missing or substituted files and a second crash within that
window leave the owner offline and the router and two survivors serving.
Restore only the original files. The launcher stops on startup failure,
router loss, loss of the leased root's identity, or two simultaneous
managed owner outages. Appended owners remain externally managed.

## Check the reference and CLI contract

Run the static checks from the repository root on macOS or Linux with the locked dependencies cached:

```sh
cargo run --offline --locked --manifest-path native/Cargo.toml --no-default-features --example repo-checks
```

It discovers production `FORGE_` names in Rust source, requires each supported setting in this reference, checks declared role rejection text and checks that the usage text retains its listed commands, including the quorum operator commands. Synthetic drift cases cover a new undocumented setting, test hooks, benchmark-only source paths, role error changes and a missing usage command.

From the repository root on Linux with the locked Rust dependencies cached, run the binary-driven configuration fixture:

```sh
cargo build --offline --locked --manifest-path native/service/Cargo.toml --bin=forge-service --example forge-verify
native/service/target/debug/examples/forge-verify native-config native/service/target/debug/forge-service
```

It checks missing-argument usage, malformed owner configuration and storage-only setting rejection by frontend and router processes. The quorum cases check malformed triple lengths, a disallowed owner group count and rejection of host or URL syntax. Each quorum case requires exit code 1, a diagnostic, empty stdout and no file creation in the configuration directory. These cases need no running voters.

Run the dedicated Linux contract tests for duplicate and overlapping ports, missing and malformed configuration, and preservation of existing files.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --test quorum_contract
```

The [large-object test suite](LARGE_OBJECTS.md#verification) checks the
128 MiB advertisement, 3 MiB batch limit and dedicated-volume reopen
through the serving CLI. The [large-router checks](VERIFICATION.md#large-object-authorities)
cover dedicated enrollment, scratch contention and strict reopen.

## Machine-readable inventory

The JSON list below is the checker's inventory. Keep each entry's role, default, accepted values, restrictions, source read site and rejection strings aligned with the operator tables and native code.

```json native-config-inventory
{
  "usageCommands": ["pod-cycle-direct-authorize CONTROL MEDIA POD_UID", "pod-cycle-direct-init CONTROL MEDIA POD_UID", "pod-cycle-direct-owner CONTROL MEDIA POD_UID PORT", "pod-cycle-init ROOT POD_UID", "pod-cycle-owner ROOT POD_UID PIN PORT", "team-copy capture SOURCE NEW_COPY", "team-copy verify SOURCE EXPECTED", "team-copy restore SOURCE EXPECTED NEW_ROOT", "local-cluster", "disposable-init ACTION_DIR OWNER_PORT...", "disposable-router ACTION_DIR PORT", "disposable-capacity ACTION_DIR [--require-writable]", "disposable-replace ACTION_DIR GENERATION ROSTER_SHA256 SLOT OLD_PIN NEW_PIN", "disposable-layout FILE CAS_MEMBERS ACTION_MEMBERS", "disposable-large-layout FILE CAS_MEMBERS ACTION_MEMBERS", "disposable-turnover-layout FILE CAS_MEMBERS ACTION_MEMBERS", "disposable-owner DIR PORT MAX_BYTES MAX_OBJECTS MAX_PARTS", "disposable-bind FILE PORT ACTION_DIR", "disposable-actions FILE PORT ACTION_DIR [--turnover MAX_ACTIONS MAX_BYTES]", "disposable-edge FILE PORT [--spool DIR]", "disposable-edge-capacity FILE [--require-writable]", "disposable-live-init FILE ROOT", "disposable-live-edge FILE ROOT PORT [--fleet FLEET_SHA256] [--spool DIR]", "disposable-live-prepare FILE ROOT PORT=PIN[,PORT=PIN...]", "disposable-live-activate FILE ROOT STAGE_SHA256", "disposable-live-status FILE ROOT [--roster]", "disposable-live-forecast FILE HEAD WIDTHS ROOT ROOT [ROOT ...]", "disposable-live-capacity FILE ROOT [--require-writable]", "disposable-live-capacity FILE ROOT --page HEAD START_SLOT", "disposable-live-init FILE ROOT --fleet COUNT", "disposable-live-init FILE ROOT --rolling COUNT", "disposable-live-replace FILE ROOT HEAD SLOT OLD_PIN PORT=PIN REPORT...", "disposable-live-prepare FILE ROOT HEAD ADDITIONS REPORT...", "disposable-live-id FILE ROOT", "disposable-live-bind FILE ROOT ROOT_IDS", "disposable-live-activate FILE ROOT STAGE_SHA256 RECEIPT...", "disposable-live-verify FILE ROOT STAGE_SHA256 RECEIPT...", "quorum-init", "quorum-init-large", "quorum-router", "quorum-pool CONFIG PORT", "quorum-status", "quorum-health", "quorum-capacity", "quorum-summary CONFIG", "quorum-replace CONFIG GENERATION PORT OLD_PIN NEW_PIN", "quorum-rebuild CONFIG GENERATION PORT NEW_PIN WORKER_REVISION", "quorum-reclaim preview/apply CONFIG GENERATION SOURCE_PORT SOURCE_PIN MAX_VICTIMS MAX_PAGES CURSOR OWNER_DIR", "quorum-inventory", "quorum-retire-action", "quorum-action-pressure preview/once/watch CONFIG GENERATION PLACEMENT_REVISION", "quorum-prepare", "quorum-grow", "quorum-abort", "quorum-resume", "cluster ACTION_DIR PORT P1,P2,P3", "cluster-edge", "cluster-live-edge", "cluster-current", "cluster-capacity", "grow-live", "prepare-member [--large|--disposable|--large-cycle] DIR", "replacement-preflight", "replace-live", "repair-status", "estimate-growth", "reconcile", "reclaim-batch", "enroll", "rebuild"],
  "variables": [
    { "name": "FORGE_LARGE_CYCLE_PIN", "role": "dedicated large cycle CAS owner", "default": "unset", "accepted": "nonzero lowercase 64-hex member pin", "restrictions": "Linux DIR PORT only; requires the original prepared directory and three sealed quotas; never set for preparation", "source": "native/service/src/cycle_owner.rs" },
    { "name": "FORGE_MAX_BYTES", "role": "owner and cluster router local stores", "default": "1073741824 bytes", "accepted": "unsigned byte count", "restrictions": "frontend rejects it", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend.rs", "text": "applies only to storage" }] },
    { "name": "FORGE_MAX_OBJECTS", "role": "owner and cluster router local stores", "default": "65536", "accepted": "unsigned count", "restrictions": "frontend rejects it", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend.rs", "text": "applies only to storage" }] },
    { "name": "FORGE_MAX_PARTS", "role": "owner and cluster router local stores", "default": "262144", "accepted": "unsigned count", "restrictions": "frontend rejects it; reclaim and tracking require at most 262144", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend.rs", "text": "applies only to storage" }] },
    { "name": "FORGE_MIN_FREE_BYTES", "role": "storage owner", "default": "0 bytes (disabled)", "accepted": "unsigned byte count", "restrictions": "frontend and cluster router reject it; sampled free bytes must cover the floor and estimated write; large scratch admission includes outstanding unwritten reservations", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend.rs", "text": "applies only to storage" }, { "file": "native/service/src/frontend/cluster.rs", "text": "is unsupported on cluster routers" }] },
    { "name": "FORGE_DISPOSABLE_HANDOFF", "role": "disposable-router and fixed or live disposable edges", "default": "unset (0)", "accepted": "0 or 1", "restrictions": "One process and five seconds from publication. Owner eviction can leave verified bytes accessible. Turnover layouts refuse enablement.", "source": "native/service/src/frontend/cluster/disposable.rs", "rejections": [{ "file": "native/service/src/main.rs", "text": "FORGE_DISPOSABLE_HANDOFF requires disposable-router or a disposable edge" }, { "file": "native/service/src/frontend/cluster/disposable.rs", "text": "FORGE_DISPOSABLE_HANDOFF must be 0 or 1" }, { "file": "native/service/src/frontend/cluster/disposable.rs", "text": "FORGE_DISPOSABLE_HANDOFF is unsupported on turnover layouts" }] },
    { "name": "FORGE_DIRECTORY_OUTPUTS", "role": "owner or action authority", "default": "unset (0)", "accepted": "0 or 1", "restrictions": "Upgrade all participants before enabling new directory publications. Old binaries cannot open upgraded action stores.", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/main.rs", "text": "FORGE_DIRECTORY_OUTPUTS must be 0 or 1" }] },
    { "name": "FORGE_LOCAL_CREATE_NEW", "role": "supervised local cluster", "default": "0", "accepted": "0 or 1", "restrictions": "1 requires a new private directory after port checks and is incompatible with strict reopen", "source": "native/service/src/local_cluster.rs" },
    { "name": "FORGE_REQUIRE_EXISTING_STORE", "role": "serving owner and cluster authority", "default": "unset (0)", "accepted": "0 or 1", "restrictions": "1 requires the regular file pair for the selected profile, a persisted member identity on a non-retaining owner, and a matching membership receipt on an authority; frontend rejects it", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend.rs", "text": "applies only to storage" }] },
    { "name": "FORGE_INVENTORY_PORT", "role": "storage owner, local cluster router or serving quorum router", "default": "unset", "accepted": "port 0-65535", "restrictions": "loopback listener; pool accepts only 0, independently per worker; routers expose mirror metrics; frontend and non-serving quorum commands reject it", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend.rs", "text": "applies only to storage" }, { "file": "native/service/src/frontend/cluster/catalog.rs", "text": "requires a serving quorum router" }] },
    { "name": "FORGE_CLUSTER_DASHBOARD", "role": "local cluster authority", "default": "unset (0)", "accepted": "0 or 1", "restrictions": "1 requires cluster, cluster-current or local-cluster and a valid FORGE_INVENTORY_PORT; loopback read-only views", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/main.rs", "text": "FORGE_CLUSTER_DASHBOARD must be 0 or 1" }, { "file": "native/service/src/main.rs", "text": "FORGE_CLUSTER_DASHBOARD=1 requires cluster or cluster-current" }, { "file": "native/service/src/main.rs", "text": "FORGE_CLUSTER_DASHBOARD=1 requires FORGE_INVENTORY_PORT" }] },
    { "name": "FORGE_TRACK_OWNERS", "role": "standard storage owner", "default": "0", "accepted": "0 or 1", "restrictions": "1 requires FORGE_INVENTORY_PORT; frontend and router reject it", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend.rs", "text": "applies only to storage" }, { "file": "native/service/src/frontend/cluster.rs", "text": "is unsupported on cluster routers" }] },
    { "name": "FORGE_CHUNK_MAPPING", "role": "dedicated direct standard owner", "default": "unset (0)", "accepted": "0 or 1", "restrictions": "1 selects a dedicated direct REAPI 2.13 mapping volume with GetChunkMapping and RegisterChunkMapping. Keep it enabled on strict reopen and offline maintenance. It rejects enabled directory outputs, retention, ownership tracking, large blobs, prefill source, local verification, guest mode and replacement mode. Frontend, cluster router and edge reject the variable.", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/main.rs", "text": "FORGE_CHUNK_MAPPING requires a dedicated standard owner" }, { "file": "native/service/src/frontend.rs", "text": "applies only to storage" }, { "file": "native/service/src/frontend/cluster.rs", "text": "is unsupported on cluster routers" }, { "file": "native/service/src/frontend/cluster/catalog.rs", "text": "is unsupported on quorum routers" }] },
    { "name": "FORGE_LARGE_BLOBS", "role": "dedicated Linux owner for direct clients or a large-object authority", "default": "unset (0)", "accepted": "0 or 1", "restrictions": "1 requires a dedicated large index and rejects enabled retention, ownership tracking and prefill source; FORGE_LOCAL_VERIFY remains 0 unless explicitly enabled for owner checks by an explicit local large authority or shared large quorum serving role; guest owners reject enablement; frontends, cluster routers and edges reject the variable", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/main.rs", "text": "FORGE_LARGE_BLOBS requires a dedicated standard owner" }, { "file": "native/service/src/frontend.rs", "text": "applies only to storage" }, { "file": "native/service/src/frontend/cluster.rs", "text": "is unsupported on cluster routers" }, { "file": "native/service/src/frontend/cluster/catalog.rs", "text": "is unsupported on quorum routers" }] },
    { "name": "FORGE_LARGE_INVENTORY", "role": "dedicated large owner", "default": "unset (0)", "accepted": "0 or 1", "restrictions": "1 requires FORGE_LARGE_BLOBS=1 and serves profile-marked read-only CAS pages; live growth requires it on all source and destination owners; frontends, cluster routers, edges and quorum routers reject the variable", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/main.rs", "text": "FORGE_LARGE_INVENTORY must be 0 or 1" }, { "file": "native/service/src/main.rs", "text": "FORGE_LARGE_INVENTORY=1 requires FORGE_LARGE_BLOBS=1" }, { "file": "native/service/src/frontend.rs", "text": "applies only to storage" }, { "file": "native/service/src/frontend/cluster.rs", "text": "is unsupported on cluster routers" }, { "file": "native/service/src/frontend/cluster/catalog.rs", "text": "is unsupported on quorum routers" }] },
    { "name": "FORGE_OWNER_STARTUP_PHASES", "role": "direct owner", "default": "0", "accepted": "0 or 1", "restrictions": "One optional stderr record during startup.", "source": "native/service/src/main.rs" },
    { "name": "FORGE_RETENTION", "role": "standard storage owner", "default": "unset (off)", "accepted": "off, fifo or second-chance", "restrictions": "frontend and router reject it; prefill source must be disabled", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend.rs", "text": "applies only to storage" }, { "file": "native/service/src/frontend/cluster.rs", "text": "is unsupported on cluster routers" }] },
    { "name": "FORGE_PREFILL_SOURCE", "role": "standard storage owner", "default": "0", "accepted": "0 or 1", "restrictions": "1 is incompatible with retention; frontend, router and local-cluster parent reject it; supervised standard owner children receive 1", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend.rs", "text": "applies only to storage" }, { "file": "native/service/src/frontend/cluster.rs", "text": "is unsupported on cluster routers" }] },
    { "name": "FORGE_REUSE_GAPS", "role": "standard storage owner", "default": "0", "accepted": "0 or 1", "restrictions": "1 requires a dedicated pinned CAS owner with strict reopen and prefill, a clean tail and no stored actions, incompatible with retention, tracking and directory outputs", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend.rs", "text": "applies only to storage" }, { "file": "native/service/src/frontend/cluster.rs", "text": "is unsupported on cluster routers" }] },
    { "name": "FORGE_FRONTEND_RAM_BYTES", "role": "frontend, serving router or disposable edge", "default": "0", "accepted": "0-268435456 bytes", "restrictions": "volatile cache only", "source": "native/service/src/frontend/ram.rs" },
    { "name": "FORGE_FRONTEND_RAM_ADMISSION", "role": "frontend, serving router or disposable edge", "default": "first-hit", "accepted": "first-hit or second-hit", "restrictions": "validated while RAM is disabled", "source": "native/service/src/frontend/ram.rs" },
    { "name": "FORGE_FRONTEND_RAM_COALESCE", "role": "frontend, serving router or disposable edge", "default": "0", "accepted": "0 or 1", "restrictions": "requires a positive RAM budget to share fills; validated while RAM is disabled", "source": "native/service/src/frontend/ram.rs" },
    { "name": "FORGE_FRONTEND_METRICS_PORT", "role": "frontend", "default": "unset", "accepted": "port 0-65535", "restrictions": "loopback /metrics; cannot equal owner port", "source": "native/service/src/frontend/ram_metrics.rs" },
    { "name": "FORGE_SHARE_READS", "role": "frontend", "default": "0", "accepted": "0 or 1", "restrictions": "cluster router rejects it", "source": "native/service/src/frontend.rs", "rejections": [{ "file": "native/service/src/frontend/cluster.rs", "text": "is unsupported on cluster routers" }] },
    { "name": "FORGE_LARGE_ACTION_ACKS", "role": "local shared large quorum-router and quorum-pool workers", "default": "unset (3)", "accepted": "2 or 3", "restrictions": "Requires a shared large two-ack catalog. Only active file-only publications may omit one owner after a fresh connection failure, two exact proofs and durable ticket renewal", "source": "native/service/src/frontend/cluster/catalog.rs", "rejections": [{ "file": "native/service/src/main.rs", "text": "FORGE_LARGE_ACTION_ACKS requires a local quorum router or pool" }, { "file": "native/service/src/frontend/cluster/catalog.rs", "text": "FORGE_LARGE_ACTION_ACKS must be 2 or 3" }, { "file": "native/service/src/frontend/cluster/catalog.rs", "text": "FORGE_LARGE_ACTION_ACKS requires a shared large catalog" }] },
    { "name": "FORGE_NEAR_OWNER_IDS", "role": "local quorum-router and quorum-pool workers", "default": "unset", "accepted": "1 to 24 distinct nonzero lowercase owner IDs in hex, comma separated", "restrictions": "Rank reads on a verified placement only. Other roles reject this setting. Unknown pins are inert", "source": "native/service/src/frontend/cluster/catalog.rs", "rejections": [{ "file": "native/service/src/main.rs", "text": "FORGE_NEAR_OWNER_IDS requires a local quorum router or pool" }, { "file": "native/service/src/frontend/cluster/catalog/nearby.rs", "text": "FORGE_NEAR_OWNER_IDS must list 1 to 24 distinct lowercase nonzero owner IDs" }] },
    { "name": "FORGE_LOCAL_VERIFY", "role": "standard and dedicated large owners, local cluster authorities, disposable-router, disposable-edge, disposable-live-edge, standard and large loopback quorum routers and pools, and standard quorum copy workers", "default": "0", "accepted": "0 or 1", "restrictions": "Enable every large owner before the authority or shared serving role and enable proposed successors before changing placement. Enable all CAS owners eligible to serve current or historical outputs before enabling a disposable edge, including new owners before preparing a placement change. Shared large serving roles use it for action lookup file proofs and require it for FORGE_LARGE_REPAIR_VERIFY=1. All large coordinators and large guest roles require it unset or 0. Standard quorum-grow and quorum-resume including guest-lab aliases, and standard quorum-replace and quorum-rebuild support it. Guest routers, other quorum commands, standalone frontends, static and live cluster edges and retaining stores refuse enablement", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/frontend/cluster/catalog.rs", "setting": "local_verification()", "text": "FORGE_LOCAL_VERIFY is unsupported for this quorum role" }, { "file": "native/service/src/frontend/cluster/catalog.rs", "setting": "local_verification()", "text": "large catalog requires streamed verification, unset FORGE_LOCAL_VERIFY" }, { "file": "native/service/src/guest/large.rs", "text": "large guest catalog requires FORGE_LOCAL_VERIFY off" }] },
    { "name": "FORGE_LARGE_REPAIR_VERIFY", "role": "local loopback quorum-router and quorum-pool", "default": "unset (0)", "accepted": "0 or 1", "restrictions": "Other commands and guest dispatch refuse either explicit value. 0 keeps the default repair policy. 1 requires a shared large two-ack catalog and FORGE_LOCAL_VERIFY=1 on the serving process and all owners. Only durable repair tickets above 16 MiB use owner-local proof after a full verified source is sealed; uploads still carry every byte and invalid or ambiguous proof cannot retire a ticket", "source": "native/service/src/frontend/cluster/catalog.rs" },
    { "name": "FORGE_CLUSTER_SPOOL_DIR", "role": "local cluster authority, large quorum serving router/pool, and large quorum-grow, quorum-resume, quorum-replace and quorum-rebuild coordinators; the pool starts its workers with private slot directories", "default": "unset (standard profile)", "accepted": "existing absolute scratch directory separate from cache stores, bootstrap and other process scratch", "restrictions": "quorum use requires the immutable large profile and FORGE_MIRROR_ACKS=2; a direct large quorum-router requires an empty canonical directory for its exclusive spool lease; a large quorum-pool requires distinct private worker-0 and worker-1 directories under its scratch parent; each large quorum copy coordinator requires its own empty canonical directory and uses one bounded file up to 128 MiB; large scratch requires O_TMPFILE and read-only reopening through /proc/self/fd; local-cluster scratch stays outside its root and role directories", "source": "native/service/src/main.rs", "rejections": [{ "file": "native/service/src/main.rs", "text": "FORGE_CLUSTER_SPOOL_DIR requires cluster, local-cluster, a large quorum router or a large quorum copy worker" }, { "file": "native/service/src/frontend/cluster/catalog/large.rs", "text": "standard quorum commands do not use FORGE_CLUSTER_SPOOL_DIR" }, { "file": "native/service/src/frontend/cluster/catalog/large.rs", "text": "large quorum routers and copy workers require FORGE_CLUSTER_SPOOL_DIR" }, { "file": "native/service/src/frontend/cluster/catalog/large.rs", "text": "large quorum scratch requires an empty absolute scratch directory" }, { "file": "native/service/src/frontend/cluster/catalog/pool.rs", "text": "quorum-pool requires one absolute scratch directory" }, { "file": "native/service/src/frontend/cluster/catalog/pool.rs", "text": "standard quorum-pool cannot use a scratch directory" }, { "file": "native/service/src/frontend/cluster/catalog/pool.rs", "text": "large quorum-pool requires FORGE_CLUSTER_SPOOL_DIR" }, { "file": "native/service/src/frontend/cluster/catalog/pool/scratch.rs", "setting": "SPOOL_SETTING", "text": "quorum-pool scratch requires an absolute path without parent traversal" }, { "file": "native/service/src/frontend/cluster/catalog/pool/scratch.rs", "setting": "SPOOL_SETTING", "text": "quorum-pool scratch requires private directories owned by its effective UID" }, { "file": "native/service/src/frontend/cluster/catalog/pool/scratch.rs", "setting": "SPOOL_SETTING", "text": "quorum-pool scratch slots must be distinct directories" }] },
    { "name": "FORGE_EDGE_REPAIR", "role": "cluster router", "default": "0", "accepted": "0 or 1", "restrictions": "requires two acknowledgements on the authority and edge", "source": "native/service/src/frontend/cluster.rs" },
    { "name": "FORGE_CLUSTER_PARALLEL", "role": "cluster router", "default": "0", "accepted": "0 or 1", "restrictions": "Parallel ByteStream writes, status, CAS presence and batch reads. Serial batch updates use bounded unary admission.", "source": "native/service/src/frontend/cluster.rs" },
    { "name": "FORGE_CLUSTER_READ_FALLBACK", "role": "ordinary cluster router", "default": "0", "accepted": "0 or 1", "restrictions": "ByteStream reads only; a large-object authority rejects 1", "source": "native/service/src/frontend/cluster.rs", "rejections": [{ "file": "native/service/src/frontend/cluster/large.rs", "text": "large cluster does not support FORGE_CLUSTER_READ_FALLBACK" }] },
    { "name": "FORGE_MIRROR_ACKS", "role": "local cluster authority including large objects, supervised launcher, edges and quorum commands", "default": "3 except pools require an explicit value", "accepted": "2 or 3", "restrictions": "large two-ack authorities require durable debt for degraded CAS writes and three verified copies for action publication; large two-ack appends require an empty repair queue and three acknowledgements on every required triple during the bridge; 2 enables single-owner recovery after launcher readiness; static edges require paired repair support with 2; quorum commands match the immutable quorum-init policy, pools require an explicit 2 or 3 with 3 restricted to standard local single-counter catalogs, and quorum appends use three acknowledgements per triple", "source": "native/service/src/frontend/cluster.rs", "rejections": [{ "file": "native/service/src/frontend/cluster/catalog/pool.rs", "text": "quorum-pool requires explicit FORGE_MIRROR_ACKS=2 or 3" }, { "file": "native/service/src/frontend/cluster/catalog/pool.rs", "text": "FORGE_MIRROR_ACKS=3 requires a standard local quorum-pool" }, { "file": "native/service/src/frontend/cluster/catalog.rs", "text": "quorum routers require two or three mirror acknowledgements" }, { "file": "native/service/src/frontend/cluster/catalog.rs", "text": "quorum-init-large requires FORGE_MIRROR_ACKS=2 and one or two owner groups" }, { "file": "native/service/src/frontend/cluster/catalog.rs", "text": "FORGE_MIRROR_ACKS must match the immutable catalog configuration" }, { "file": "native/service/src/frontend/cluster/catalog/operations/debt.rs", "setting": "record::MAX_DEBT", "text": "catalog repair backlog full" }] },
    { "name": "FORGE_PREFILL_DEFER", "role": "prefill command", "default": "0", "accepted": "0 or 1", "restrictions": "one unavailable source per group per invocation", "source": "native/service/src/frontend/cluster/prefill.rs" },
    { "name": "FORGE_PREFILL_MIB_PER_SECOND", "role": "prefill, quorum-prepare, quorum-grow, quorum-resume, quorum-replace and quorum-rebuild commands", "default": "64", "accepted": "1-4096 MiB/s", "restrictions": "quorum-prepare validates the rate; not read by running services", "source": "native/service/src/frontend/cluster/prefill.rs" },
    { "name": "FORGE_SCRUB_PARALLEL", "role": "scrub command", "default": "0 (serial)", "accepted": "0 or 1", "restrictions": "at most 16 MiB of client payload buffers; larger digests use serial reads", "source": "native/service/src/frontend/cluster/scrub.rs" }
  ]
}
```
