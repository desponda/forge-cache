# Grow a disposable CAS layout

Add storage once to a running disposable cache. Start with live edges and
an immutable action-shard layout. Grow from one owner to three, for
example, without restarting either edge or copying existing blobs.

For multiple additions or disk replacement, start with
[rolling roots](OWNER_ROTATION.md#add-capacity). The procedure here
supports one addition.

These examples use standard owners. For outputs above 16 MiB, follow
[the large layout steps](DISPOSABLE_LARGE.md#add-capacity-while-serving)
for preparation, inventory and edge scratch. Both profiles use the same
activation and recovery procedure. Never mix them in one layout.

Choose the control layout **before** starting edges. This guide uses one
private state directory on one trusted Linux host. For two to eight
independent directories, use the [fleet procedure](DISPOSABLE_FLEET.md)
from initialization onward. Each directory uses local advisory locks.
Keep it on stable local storage, even with disposable payload disks.
Do not share it over a network filesystem.

The action-shard map and action-store roster stay unchanged. The target can
contain at most eight CAS owners, including the original owners. New owners
must be distinct prepared stores. Keep both old and new owner directories
provisioned after activation. The two read locations for a moved key usually hold just one copy.

## Prepare the live edge state

First follow [the existing independent action-shard setup](DISPOSABLE_CACHE.md#independent-action-shards)
to prepare CAS owners, bind action stores, and create the immutable map. Use
the same map and one private local root on every edge. Create that root once
before starting edges. The initializer creates `ROOT` and rejects an existing path. Do not change or replace the map after initialization.

```sh
set -eu
FORGE=/absolute/path/to/forge-service
MAP="$HOME/forge-action-shards-01/layout"
ROOT="$HOME/forge-live-growth-01"
umask 077
"$FORGE" disposable-live-init "$MAP" "$ROOT"
```

Start the CAS and action owners as in the setup guide. In the shell where
you initialized the state, start both edges. Keep the same shell open for
the remaining commands.
Do not leave a static `disposable-edge` process serving this layout.
The port announcement is not proof of an active placement. Check lifecycle
state with `disposable-live-status`.

```sh
"$FORGE" disposable-live-edge "$MAP" "$ROOT" 19000 &
EDGE_A=$!
"$FORGE" disposable-live-edge "$MAP" "$ROOT" 19001 &
EDGE_B=$!
```

Before adding a store, inspect the state and record the current map identity.
Do not run initialization again on an existing root.

```sh
"$FORGE" disposable-live-status "$MAP" "$ROOT"
```

## Stage additional owners

Provision each candidate on its intended local volume. Keep it isolated from
other writers and enable the owner prefill service. Use one unused port and
the exact pin printed by `prepare-member` for each candidate.

```sh
NEW_DIR="$HOME/forge-action-shards-01/cas-new"
NEW_PORT=19103
mkdir -m 700 "$NEW_DIR"
NEW_PIN=$("$FORGE" prepare-member "$NEW_DIR")
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 \
  "$FORGE" "$NEW_DIR" "$NEW_PORT" > "$ROOT.owner.log" 2>&1 &
NEW_PID=$!
# Check the announced endpoint before staging. Stop if the owner exits.
for n in $(seq 1 100); do
  kill -0 "$NEW_PID"
  if grep -Fxq "127.0.0.1:$NEW_PORT" "$ROOT.owner.log"; then break; fi
  sleep 0.1
done
grep -Fx "127.0.0.1:$NEW_PORT" "$ROOT.owner.log"
```

With the new owner running, stage its port and pin. To add more than one
owner, give the ordered additions as comma-separated `PORT=PIN` entries.
Each append is calculated privately and only the final target is exposed.
The command checks the identities and writability of the additions, then
publishes their ordered route plan. No payload is copied. In the example
above, keep the owner and its shell running through the trial.

```sh
"$FORGE" disposable-live-prepare "$MAP" "$ROOT" "$NEW_PORT=$NEW_PIN"
```

Keep the returned one-line JSON. It reports `phase`, `base_sha256`,
`stage_sha256`, `original_owners`, `target_owners`, `moved_buckets`, and
`total_buckets` (`65536`). The stage hash is the exact operand needed for
activation. During `prepared`, reads check the base first and try the final
placement only for moved misses. Writes still go to the base placement.
In `base`, reads and writes use the original placement.

## Activate after edge uptake

Every edge must have installed the prepared dual-read behavior before
activation. The activation command takes a nonblocking exclusive lock on the
shared root. If it reports busy, an edge still holds the base-only shared
lock. Retry a bounded number of times while checking edge rollout. On any
other error, inspect status before taking another action.

```sh
"$FORGE" disposable-live-status "$MAP" "$ROOT"
# Set this to the stage_sha256 returned by disposable-live-prepare.
STAGE_SHA256=replace-with-the-returned-lowercase-sha256
"$FORGE" disposable-live-activate "$MAP" "$ROOT" "$STAGE_SHA256"
```

Activation probes the added stores again. It reports success after the
active state is durable and each participating edge has installed the new
write destination or exited. A request already in flight can still finish
on the old owner. In
`active`, reads check the final placement first and fall back to the base
only for moved misses. Writes go to the final placement. Check status after
activation and keep the old and new stores online. A lost command response
leaves the outcome uncertain. Read status before retrying.

`disposable-live-status` reports the committed view after checking the
adoption lock. A busy or timed-out transition can already be durable.
Wait for the participating edges to resume or stop and check again.
The check covers processes using this root. It cannot establish that any
edge is running or prove the health of storage. Query the current write
owners with the capacity command. A partial sample has unknown totals.

```sh
"$FORGE" disposable-live-capacity "$MAP" "$ROOT" --require-writable
```

The only fallback is a read of a moved digest after a verified miss or an
opening disconnect that qualifies as a miss. A corrupt reply, a wrong pin
or a timeout remains an error even if the other owner has a good copy.
CAS batch reads and presence checks share a five-second budget across the
two placements. There is one write destination. A client uploading an old
digest again after activation can leave bytes on both owners.

## Inspect a wide rolling roster in pages

On an active rolling root, copy the current `head_sha256` from
`disposable-live-status FILE ROOT --roster`. Request one page at a time:

```sh
"$FORGE" disposable-live-capacity "$MAP" "$ROOT" --page "$HEAD" 0
"$FORGE" disposable-live-capacity "$MAP" "$ROOT" --page "$HEAD" 8
```

Start slots are zero-based and aligned to eight. Request a start only
when it is below `owner_count`. Each page covers `[start_slot, end_slot)`
and reports one observation per absolute slot, with its configured port.
The head binds the ordered ports and pins. Compare it with the local roster.
The page does not print raw pins, paths or upstream errors. Failed probes
have a status and null capacity. A stale or prepared epoch prevents a
page. If the durable epoch changes during probing, the command discards
the report and exits with an error.

Only the requested slice is probed, with the existing two-second budget
including admission. The report marks edge adoption as unobserved. It
contains no fleet total and cannot be combined with `--require-writable`.
Use the existing capacity command for the strict check. To compare pages,
require one exact partition with the same root, fleet, layout, generation,
phase, head and owner count. Reject duplicates, gaps, overlaps and changed
slots or ports. Page readings occur at different times.

## Failure handling and limits

On an error, stop and inspect `disposable-live-status`. Preserve the map,
root, all owner directories, and the exact stage hash. Do not recreate the
root, edit the map, or guess a new activation hash. If status is `prepared`,
resolve edge uptake and retry activation only with the recorded hash. If it
is `active`, continue with the final placement. This flow has no rollback or
owner-removal command. Never remove an interrupted `.pending` file or
replace a state directory under a running process. If a partial publication
prevents progress, preserve its files for diagnosis. Existing edges keep
their last validated routing until they can adopt the next record. A
replacement installation requires a fresh layout and state.

This operation changes CAS placement only. It does not move action records,
remove the base copies, provision a second copy, or promise a performance
improvement. Keep the old volumes because moved objects can still be read
from the base fallback. Use the working local build path if an owner or
edge is unavailable.

When finished, stop the two edges and the added owner before closing this shell.
Stop the original stores separately. Preserve all their directories for reopen.

```sh
kill -TERM "$EDGE_A" "$EDGE_B"
wait "$EDGE_A"
wait "$EDGE_B"
kill -TERM "$NEW_PID"
wait "$NEW_PID"
```
