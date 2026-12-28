# Disposable sharded cache

The standard setup routes each digest to one standard owner. For files
over 16 MiB, provision a separate [large layout](DISPOSABLE_LARGE.md)
with dedicated owners and private scratch per edge. Choose
[live edges](DISPOSABLE_LARGE.md#add-capacity-while-serving) at setup
if you plan to add CAS capacity while serving. Use this cache for
trusted, throwaway builds on a local host. It provides no replica-loss
tolerance, repair queue or backup. Losing an owner store loses the cached
objects assigned to it. The replicated profiles
still target three copies, including when they accept two acknowledgements.
See the [capacity comparison](CHOOSE_A_CACHE.md#how-many-copies-will-i-pay-for).

For a single router, use ordinary owner stores and a local authority
directory. For multiple routers, see [independent action shards](#independent-action-shards).
Strictly restarting the same stores preserves their contents when the
underlying filesystem preserves them. A temporary filesystem can disappear
on reboot. A local disk is still only one copy and is not a recovery source.
Losing the authority directory also loses its placement and action records.
Keep the authority and owner directories private and separate from any
existing cache. Do not point initialization at a standard or quorum catalog.
Never take hard-linked copies or modify files while an authority is in use.
The router and replacement tool refuse a shared index, payload file or
placement manifest before recovering a pending replacement. Stop all
writers before separating a copy. Preserve the matching receipt and roster.

## Start four shards on one Linux host

Use the [foreground launcher](../test/disposable-cache/start.sh) with a
private, unused absolute path. It starts four owners and the router. Stop
with Ctrl-C or SIGTERM. Keep the same base port when restarting.

```sh
export FORGE_SERVICE=/absolute/path/to/forge-service
bash test/disposable-cache/start.sh --new "$HOME/forge-local" 19000
# After a clean stop, use this in place of --new.
bash test/disposable-cache/start.sh --resume "$HOME/forge-local" 19000
```

Point Bazel at `--remote_cache=grpc://127.0.0.1:19000`. Resume checks
the existing stores and the current pinned roster. It refuses an absent
store. Directory count alone tells you nothing about independent disks.
For separate mounts, verify the devices and pre-provision them explicitly.
Use Bash 4.4 or newer, procfs, GNU coreutils, flock and ss.

## Start a fresh instance

On a trusted Linux host, choose an unused directory below your home
and prepare one, two, four or eight distinct
standard owner stores. Keep owner and authority state out of shared or
production data paths.

```sh
umask 077
FORGE=/absolute/path/to/forge-service
ROOT="$HOME/forge-disposable-01"
mkdir -m 700 "$ROOT"
mkdir -m 700 "$ROOT/authority" "$ROOT/owner-1" "$ROOT/owner-2"
"$FORGE" prepare-member "$ROOT/owner-1"
"$FORGE" prepare-member "$ROOT/owner-2"
```

Run each owner in its own terminal with the same `FORGE` and `ROOT` shell
variables. Leave both running. Use strict reopen even on the first start
after preparation.

```sh
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 "$FORGE" "$ROOT/owner-1" 19101
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 "$FORGE" "$ROOT/owner-2" 19102
```

After the selected owners are healthy, initialize the fresh authority with
their ports in order. Add one port per prepared owner. For this two-owner
example, each digest maps to exactly one of those owners.

```sh
"$FORGE" disposable-init "$ROOT/authority" 19101 19102
```

Keep the router stopped for the capacity check. This opens the existing
action database exclusively and matches its receipt to the checksummed
roster. A report with `"complete": false` leaves aggregate totals null
when even one owner cannot be checked. Inspect per-owner status, including
write fences, before starting the router. Each owner has its own quota.
A free byte on one owner cannot serve a write assigned to another.

```sh
"$FORGE" disposable-capacity "$ROOT/authority"
"$FORGE" disposable-capacity "$ROOT/authority" --require-writable &&
  "$FORGE" disposable-router "$ROOT/authority" 19000
```

For a cache-only Bazel trial set `--remote_cache=grpc://127.0.0.1:19000`,
`--remote_instance_name=`, `--remote_executor=` and
`--noremote_cache_compression`. Use the
[read and write outage trial](../test/disposable-cache/README.md) to
rehearse the tradeoff on a fresh cache. Blobs are limited to 16 MiB.
Use the plain capacity report for diagnosis. The strict variant prints
the same fields and exits unsuccessfully if any pinned owner fails to
answer or reports a write fence. It cannot reserve quota or guarantee a
subsequent write. Owners must expose the capacity method through
`FORGE_PREFILL_SOURCE=1`. This option applies to the owners only.

The local authority uses fixed slots and ports. To add storage online,
start with [live edges](DISPOSABLE_GROWTH.md) and independent action
shards. The router, fixed edges and live edges can each
[cache verified reads in RAM](ROUTER_RAM.md#disposable-one-copy-router-and-edge).
Reserve a separate budget for each serving process.

Keep the router and owner ports private to the trusted local build
environment. This profile has a local authority and no failover router.
Do not run `disposable-init` over an existing authority directory. Preserve
an uncertain or failed directory for diagnosis and use a fresh root for a
new trial.

## Misses, writes and downloads

A verified `NOT_FOUND` for an object, or a typed connection refusal/reset
before any response evidence, is a cache miss on reads. If an ActionResult
references an object that is already absent, the router must withhold that
hit so the build can execute again. A miss is not permission to ignore
timeouts, other transport errors, corruption, a wrong owner pin, unsupported
data, admission refusal or a malformed response. Those failures remain
errors.

There is no second storage owner or repair path. By default, when
the owner for a digest goes away its downloads miss. Bazel can still
finish a cache-only build with a failed-upload warning. A write must
receive the selected owner's exact successful acknowledgement before it
can be acknowledged. An unavailable owner is not a successful write and
must not produce a published ActionResult.

The optional router RAM cache affects eligible CAS read responses only. It
does not bypass ActionCache output-closure verification, change
`FindMissingBlobs`, `QueryWriteStatus` or mutations, or populate from an
upload. A warm byte read may survive an owner outage while resident, but an
ActionResult lookup still follows its normal proof path.

Bazel may download outputs after accepting an ActionResult. The lookup
checks the referenced bytes at that time. By default it reserves no
bytes for the later ByteStream request. If the sole copy disappears after the hit, the
download can fail. Re-run the build against a working cache or allow local
execution. Do not use this profile where that loss window is unacceptable.

## Keep outputs for immediate download

For builds that download small outputs promptly through the same router,
start the router with the following setting after enrollment.

```sh
FORGE_DISPOSABLE_HANDOFF=1 "$FORGE" disposable-router "$ROOT/authority" 19000
```

Fixed and live disposable edges accept the same setting. Enable it on
each frontend and keep a build on one process for lookup and download.
Each process has an independent budget. [Large edges](DISPOSABLE_LARGE.md#keep-a-large-output-for-immediate-download)
can reserve one large output in scratch alongside small companions.

Before returning a hit the frontend verifies every output on its enrolled
owner. It holds the verified bytes for **five seconds from publication**.
Small outputs use RAM. A matching ByteStream or batch read in that window can
finish even if the owner disappears. Ranges share the verified allocation.
An additional download does not extend the window. Another fully
verified action hit can renew it. A fresh action lookup must still
contact storage, and `FindMissingBlobs` still describes owner availability.

You can also enable the [recency cache](ROUTER_RAM.md#disposable-one-copy-router-and-edge).
Downloads check the action window first. Its bytes do not enter the
recency cache, and recency pressure cannot shorten the window. After it
expires, a digest already resident in the recency cache may still be read.
Plan memory for both budgets when enabled together.

Each standard action must fit **32 distinct digests and 16 MiB** in
total, including Tree records, files and logs. Repeated references count once.
Each frontend has **256 slots and 64 MiB** for these buffers combined,
including reservations during proof and slices still held by responses.
Allow extra memory for RPCs, metadata and allocation overhead. If a
complete action cannot fit, the lookup returns a miss. The router
still checks the owners and reports hard errors. Large actions and
slow consumers can therefore increase local execution.

If owner eviction or access changes must immediately prevent new downloads
through a frontend, leave both `FORGE_DISPOSABLE_HANDOFF` and
`FORGE_FRONTEND_RAM_BYTES` disabled there. Any client of the same trusted
frontend can read a retained digest. A restart clears both caches. A
delayed download, a different router or a lost router can still leave the
build without its output. See the [Bazel check](VERIFICATION.md#download-after-a-hit)
and the [design limits](decisions/0039-action-handoff.md).

## Replace a lost owner

This procedure applies only to the single `disposable-router` authority.
It cannot change the fixed map used by `disposable-edge`.

A replacement starts cold. Keep the action authority on stable storage.
A lookup rechecks every output. An action with all its data on healthy
owners can still hit. An action with a missing output can hit again once
the same bytes have been rebuilt and uploaded.

1. Drain the router and prevent any version of it from starting until
   replacement and recovery are complete. Fence the old writer, its
   backing device and any automatic restart. Preserve the old volume
   separately if possible. Leave the other owners running.
2. Verify the intended new mount in the same environment that will run
   the owner. Prepare a fresh private directory on that device. Keep
   clients and other writers off the candidate. Save the returned pin.
3. Start the replacement at the original address. The following commands
   replace slot 0 at port 19101 in the two-owner example. Set `NEW_DIR`
   to the verified empty directory. For a launcher-managed cache, provision
   the replacement at the original `$ROOT/owner-$slot` path. The launcher
   always reopens that path. Stop the launcher first, start all surviving
   owners manually on their recorded ports in strict mode, and use the
   recorded port for the candidate. Run the owner in a second terminal.

```sh
"$FORGE" prepare-member "$NEW_DIR" &&
  FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 "$FORGE" "$NEW_DIR" 19101
```

4. Inspect `$ROOT/authority/placement.v1`. The original v1 header denotes
   generation 1. A v2 header gives the current generation. Select the
   old pin from the current port row, skipping history. Use the SHA-256
   of the entire file including the checksum line and final newline.
   Save all operands before invoking the command. Supply `NEW_PIN` from
   preparation and compare `OLD_PIN` and the generation to your records.

```sh
sha256sum "$ROOT/authority/placement.v1"
"$FORGE" disposable-replace "$ROOT/authority" "$GENERATION" "$ROSTER_SHA256" 0 "$OLD_PIN" "$NEW_PIN"
"$FORGE" disposable-capacity "$ROOT/authority" --require-writable
```

5. Confirm the new generation and whole-file digest. Restart the router
   only after the strict check passes. After a launcher-managed change,
   stop the manually started owners and use `--resume` with the same
   base and the expected directory layout.

If interrupted, keep traffic stopped. Retry with the **same saved
operands**. The exact last change returns its receipt even after refill.
A receipt establishes the committed identity. The separate capacity
check establishes current readiness. A mismatched generation or identity,
invalid receipt, reused pin, or nonempty fresh candidate requires
investigation. Never repair a mismatch by editing the roster. Even a
failed command may first resolve a prepared change on strict open.
The [replacement decision](decisions/0037-disposable-replacement.md)
describes the 256-change limit and recovery boundaries.

## Avoid fetching outputs twice on a hit

By default, the router streams each dependency before returning an action.
Downloading the result later can send those bytes through the router a
second time. To check file contents at the storage process, start **every**
pinned CAS owner with `FORGE_LOCAL_VERIFY=1`. This includes dedicated
large owners for [large layouts](DISPOSABLE_LARGE.md). Use the same flag
on `disposable-router`, `disposable-edge` or `disposable-live-edge`.
For live growth, also enable it on every new owner before preparation.
On a confirmed opening miss the edge checks only the key’s enrolled
historical homes, once each, under one deadline. The edge forwards the
remaining time to each verifier. It discards a reply at or after the
deadline, even if a receipt or a miss arrived while the edge was busy.
A retired pin cannot contribute to a fresh proof. Unsupported verification,
identity errors and failed terminal status stop the lookup.
Keep the action stores unchanged. For a local authority, run the following in
separate terminals after preparing the stores and initializing the authority.

```sh
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_LOCAL_VERIFY=1 "$FORGE" "$ROOT/owner-1" 19101
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_LOCAL_VERIFY=1 "$FORGE" "$ROOT/owner-2" 19102
FORGE_LOCAL_VERIFY=1 "$FORGE" disposable-router "$ROOT/authority" 19000
```

An action lookup checks each distinct file, including output tree leaves,
with a fresh digest and size receipt from its owner. The router still reads
Tree descriptors and streams bytes when publishing an action. Verification
alone cannot protect the interval between a hit and its download.

With the [download window](#keep-outputs-for-immediate-download) enabled,
the first reservation for a file needs a verified full read to fill RAM.
A later action lookup can use an owner receipt while those bytes are held.
It must still prove every file against storage. A retained file can serve
a download even if the next action lookup fails.

A router can start while a peer is offline. If a reachable owner lacks the
verifier, a lookup that needs it returns an error. There is no silent retry
as a full read. A pin mismatch, invalid proof or interrupted response also
fails the lookup. The [outage rules](#misses-writes-and-downloads) still
apply before the owner responds. To roll back, first restart the router or edges
with the flag unset or `0`. Then disable the verifier on the owners.

See [measuring lookup traffic](VERIFICATION.md#one-copy-action-lookup-traffic)
for a controlled test and the limits of these measurements.

## Restart and cost

Stop the router and each owner cleanly. Restart owners against the same
directories with `FORGE_REQUIRE_EXISTING_STORE=1`, then restart the router
with the same authority directory and port:

```sh
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 "$FORGE" "$ROOT/owner-1" 19101
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 "$FORGE" "$ROOT/owner-2" 19102
"$FORGE" disposable-router "$ROOT/authority" 19000
```

Do not initialize again on restart. A missing or replaced store is not an
empty store to adopt. Preserve it and investigate before starting a new
instance.

One payload copy avoids the extra owner payload writes of replicated
profiles. It does not remove digest checks, index and authority writes,
filesystem metadata or required durability work. Device totals can also
include other traffic. No measured write-amplification or performance
claim is established by this guide.

## Independent action shards

For one online CAS expansion, prepare the map and stores below, then
start live edges with [one control directory](DISPOSABLE_GROWTH.md) or
[a fixed fleet of directories](DISPOSABLE_FLEET.md). Every serving edge
must participate from startup. A plain `disposable-edge` keeps the old
map and would miss newly placed data.

Use this separate layout to share action results between stateless edges
without tripling payload storage. It is an opt-in, trusted loopback trial.
Choose 1, 2, 4 or 8 standard CAS owners and 2, 4 or 8 action stores.
Prepare a new, private directory per store. All pins and ports must be
distinct. Keep the map outside all store directories. Name it `layout`
or use a `.layout` suffix, for example `team.layout`. This keeps the map
separate from store markers and staging files. Bind the action stores
once, before they hold any records.

```sh
set -eu
umask 077
FORGE=/absolute/path/to/forge-service
ROOT="$HOME/forge-action-shards-01"
MAP="$ROOT/layout"
mkdir "$ROOT"
for store in cas0 cas1 ac0 ac1
do
    mkdir "$ROOT/$store"
    "$FORGE" prepare-member "$ROOT/$store" > "$ROOT/$store.pin"
done
CAS_MEMBERS="19101=$(cat "$ROOT/cas0.pin"),19102=$(cat "$ROOT/cas1.pin")"
ACTION_MEMBERS="19201=$(cat "$ROOT/ac0.pin"),19202=$(cat "$ROOT/ac1.pin")"
"$FORGE" disposable-layout "$MAP" "$CAS_MEMBERS" "$ACTION_MEMBERS"
"$FORGE" disposable-bind "$MAP" 19201 "$ROOT/ac0"
"$FORGE" disposable-bind "$MAP" 19202 "$ROOT/ac1"
```

Run each command in its own shell with the same `FORGE`, `MAP` and `ROOT`
values. Both edges serve Bazel. Keep all four storage listeners private.
Their startup lines indicate bound ports, not end-to-end readiness.

```sh
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 "$FORGE" "$ROOT/cas0" 19101
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 "$FORGE" "$ROOT/cas1" 19102
"$FORGE" disposable-actions "$MAP" 19201 "$ROOT/ac0"
"$FORGE" disposable-actions "$MAP" 19202 "$ROOT/ac1"
"$FORGE" disposable-edge "$MAP" 19000
"$FORGE" disposable-edge "$MAP" 19001
```

Check CAS storage while both edges are live. Use a shell with the owner
options unset.

```sh
"$FORGE" disposable-edge-capacity "$MAP" --require-writable
```

Each owner must answer for its enrolled identity. The report contains
one row per CAS slot. Missing observations leave aggregate totals unknown.
The strict check prints the report and exits nonzero if a slot is missing
or write-fenced. Run a build through each edge to check action storage.
The capacity check reads only CAS counters. Fixed turnover owners also
support this check without enabling a separate inventory service.
Writable means that the storage segment can accept writes. Admission
still depends on the requested chunks and available space.

For restart, repeat only the listener commands. Keep the exact layout
and stores paired. The file is created exclusively. Changing a port, pin
or list order changes the binding. A fresh layout requires fresh stores.
Stop a failed deployment before replacing it. Never silently remove a
member from the list. The single-router `disposable-capacity` command
does not cover this layout.

To add storage repeatedly or replace lost CAS volumes while serving, use
[rolling control roots](OWNER_ROTATION.md). These keep the layout
file and the action stores fixed. A failed disk costs only its missing
data. The other slots can serve during replacement.

A static layout or ordinary growth root cannot enroll a replacement.
The local router's `disposable-replace` does not work on any of these
multi-edge layouts. Permanent loss of an action volume still requires a
fresh layout and a cold cache. Keep old volumes isolated if the exact set
may be recoverable.

Every action goes to one record shard. The edge checks all dependencies
against their assigned owners even if another edge verified them earlier.
A refused connection at lookup can become an affected miss. A partial
reply, wrong pin or invalid record remains an error. While an action
store is unavailable, other record shards can still serve results whose
dependencies survive. Published objects have no second copy. Lost
acknowledgements, a full shard or loss during download can fail a client
request. Keep a working local build path.

Run the [two-edge trial](VERIFICATION.md#one-copy-action-shards) before
evaluating this design. It starts an isolated deployment. Check your own
listeners separately by building through one edge and repeating from a
clean output base with uploads disabled through the other. Verify the
remote hits and compare outputs. [Decision 0040](decisions/0040-disposable-action-shards.md)
explains the routing and failure boundaries.

## Reuse a fixed amount of CAS space

Use the [pressure trial](VERIFICATION.md#one-copy-cas-turnover) to test
eviction before enabling it. Use a dedicated turnover layout for
rebuildable blobs on trusted Linux loopback. An action record can
outlive its output. The edge checks dependencies again on lookup, but
there is no download lease. Budget for misses, failed admissions and a
strict restart after an uncertain write.

Follow [independent action shards](#independent-action-shards) with
fresh directories and these changes.

1. Prepare only the CAS stores with `prepare-member --disposable DIR`.
   Keep ordinary pins for the separate action stores.
2. Start each CAS with `disposable-owner DIR PORT MAX_BYTES MAX_OBJECTS MAX_PARTS`
   before creating the layout. Use positive decimal integers. The maxima
   are 1 TiB of segment space, 65,536 objects and 262,144 manifest parts
   per owner. Reserve extra disk for the index and filesystem overhead.
   Keep the same limits and pins on restart.
3. Run `disposable-turnover-layout FILE CAS_MEMBERS ACTION_MEMBERS`
   once. It verifies each live CAS identity and serving profile. Bind
   and start the action shards and edges as in the fixed layout.
4. Keep the map and all store roots. Restart the same owners, action
   servers and edges without preparing, enrolling or binding again.

### Grow or replace turnover owners while serving

Use [rolling fleet enrollment and operator receipts](OWNER_ROTATION.md)
with the turnover layout. Initialize every root with
`disposable-live-init FILE ROOT --rolling COUNT`, bind all roots, and
start each edge with `disposable-live-edge FILE ROOT PORT --fleet FLEET_SHA256`.
The ordinary local and one-append fleet modes refuse turnover layouts.
Initial turnover layouts accept 1, 2, 4 or 8 CAS owners. A rolling fleet
can grow to 1,024 owners in steps of up to eight. Upgrade all participants
before a second addition or before crossing eight slots.

Prepare each added or replacement CAS directory with
`prepare-member --disposable DIR` and serve it with `disposable-owner`
before supplying its `PORT=PIN` to prepare or replace. Every reachable
candidate must present its exact turnover identity and capacity at
prepare and activation. Prepare requires an empty candidate. Follow the
rolling receipt protocol for each append or replacement before starting
another. Fence a failed owner before replacing its pin. Restart existing
roots and owners on the original layout and enrolled identities.

`disposable-live-capacity FILE ROOT --require-writable` checks the complete
active roster and segment writability. A writable full owner can still
refuse an upload when the bounded replacement search finds no safe fit.
A successful write may evict the only copy of an older blob. Historical
routes allow reads from earlier homes without copying payloads. Each
GetActionResult requires fresh proof even when its record survives.
Turnover edges require streamed verification and disable RAM reads and
the post-hit download window. A hit can lose a
dependency before a later download, so clients must be able to rebuild.

An ordinary or large store cannot join this layout, and no in-place
conversion is available. The blob limit is 16 MiB. Read [the placement
decision](decisions/0050-disposable-turnover.md) for write and recovery limits.

For mixed-size turnover through 128 MiB on separate rolling roots, use
the [dedicated large cycle owner](DISPOSABLE_CYCLE.md).

## Make room for new action records

By default a shard at its limit refuses new records. To make room
automatically, stop just that action listener and start it again with a
record and encoded-byte budget. For the first action store above, this
example allows 32,768 results and 256 MiB of encoded records.

```sh
"$FORGE" disposable-actions "$MAP" 19201 "$ROOT/ac0" --turnover 32768 268435456
```

Each shard has its own setting. Supply it on each restart. The process
refuses limits below the existing usage without deleting anything.
To stop automatic retirement, restart that listener without the option.
Already retired results will need a rebuild. The option applies to
standard, large and turnover layouts. It leaves payload storage unchanged.
You can combine it with CAS turnover on enrolled rolling roots. The limits
are independent. Retirement of an action does not release CAS space.
Eviction of a blob can make an existing action miss. If the blob is
uploaded again, a surviving action record can hit after fresh verification.
The rolling turnover layout still refuses the RAM download window.

A fetched record gets one second chance in memory. If removing small
cold records would exceed the victim limit, the shard can retire a
larger hot record within the same search. The next restart
forgets recent use. When the required space exceeds the bounded search
or available disk space, publication can still fail. The byte budget
covers the encoded results, so reserve extra space for the database and
its pending transaction. See the [limits](NATIVE_CONFIG.md) and
[pressure tests](VERIFICATION.md#action-turnover-under-pressure).
