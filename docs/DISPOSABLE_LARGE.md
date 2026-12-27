# One-copy cache for large outputs

Use this opt-in Linux profile for a trusted loopback cache with one durable
CAS destination per write. Start fixed edges for an unchanging layout
or [live edges](#add-capacity-while-serving) for future expansion.
Both use a fixed set of action shards. Use fresh stores and a fresh map.
Use [rolling enrollment](OWNER_ROTATION.md#set-up-the-fleet-once) if the
live fleet must grow repeatedly or replace lost CAS slots.
A standard CAS owner cannot join a large layout.

## Provision two CAS owners and two action stores

Set the same absolute paths in each shell. Choose a fresh private root and
unused ports. Use local filesystems that support anonymous temporary files
(`O_TMPFILE`) and read-only reopening through `/proc/self/fd` for the CAS
owners and edge spools. Put the map outside the stores and spools.

```sh
set -eu
umask 077
FORGE=/absolute/path/to/forge-service
ROOT="$HOME/forge-disposable-large-01"
mkdir "$ROOT"
ROOT=$(cd "$ROOT" && pwd -P)
MAP="$ROOT/layout"
mkdir "$ROOT/cas0" "$ROOT/cas1" "$ROOT/ac0" "$ROOT/ac1" \
    "$ROOT/spool0" "$ROOT/spool1"

for store in cas0 cas1
do
    env -i PATH="$PATH" "$FORGE" prepare-member --large "$ROOT/$store" > "$ROOT/$store.pin"
done
for store in ac0 ac1
do
    env -i PATH="$PATH" "$FORGE" prepare-member "$ROOT/$store" > "$ROOT/$store.pin"
done
```

Start each CAS command in its own shell and wait for both listeners.
Strict open requires the prepared stores. Leave prefill, retention,
large inventory and local verification unset for the fixed commands below.
For complete live capacity reports, enable `FORGE_LARGE_INVENTORY=1`
on the original owners too. The map checks each large
owner's typed pin and capability directly. It does not require owner
inventory or `FORGE_INVENTORY_PORT`.

```sh
env -i PATH="$PATH" FORGE_LARGE_BLOBS=1 FORGE_REQUIRE_EXISTING_STORE=1 \
    "$FORGE" "$ROOT/cas0" 19101
env -i PATH="$PATH" FORGE_LARGE_BLOBS=1 FORGE_REQUIRE_EXISTING_STORE=1 \
    "$FORGE" "$ROOT/cas1" 19102
```

Create the map once with both CAS owners online. Enrollment checks their
large-owner pins and capability. Bind each stopped action store to its
assigned slot before starting it.

```sh
CAS_MEMBERS="19101=$(cat "$ROOT/cas0.pin"),19102=$(cat "$ROOT/cas1.pin")"
ACTION_MEMBERS="19201=$(cat "$ROOT/ac0.pin"),19202=$(cat "$ROOT/ac1.pin")"
env -i PATH="$PATH" "$FORGE" disposable-large-layout "$MAP" "$CAS_MEMBERS" "$ACTION_MEMBERS"
env -i PATH="$PATH" "$FORGE" disposable-bind "$MAP" 19201 "$ROOT/ac0"
env -i PATH="$PATH" "$FORGE" disposable-bind "$MAP" 19202 "$ROOT/ac1"
```

Start each action store and edge in its own shell. For live expansion,
use the first two commands below and start [live edges](#add-capacity-while-serving)
in place of the final two commands. Give each edge a separate,
empty private spool at a stable, canonical absolute path. The directory is
leased exclusively. Keep the action stores and CAS ports private. Clients
use `grpc://127.0.0.1:19000` or `grpc://127.0.0.1:19001`.
`--spool DIR` is mandatory for this large map. Each edge allows two
simultaneous scratch files and limits their total to 256 MiB. There is no
larger default or runtime override.

```sh
env -i PATH="$PATH" "$FORGE" disposable-actions "$MAP" 19201 "$ROOT/ac0"
env -i PATH="$PATH" "$FORGE" disposable-actions "$MAP" 19202 "$ROOT/ac1"
env -i PATH="$PATH" "$FORGE" disposable-edge "$MAP" 19000 --spool "$ROOT/spool0"
env -i PATH="$PATH" "$FORGE" disposable-edge "$MAP" 19001 --spool "$ROOT/spool1"
```

Directory outputs are disabled by default. If builds publish Tree-backed
outputs, add `FORGE_DIRECTORY_OUTPUTS=1` to each edge command. Keep the
setting the same on both edges. Do not set it on the action stores.

## Add capacity while serving

Choose this path before the first public request. Initialize the local
control directory once, then run each edge in a separate shell. Use
durable local storage for the control directory. Leave both edges up
during the addition. Stop if any operator command fails.

```sh
STATE="$ROOT/growth"
env -i PATH="$PATH" "$FORGE" disposable-live-init "$MAP" "$STATE"
env -i PATH="$PATH" "$FORGE" disposable-live-edge "$MAP" "$STATE" 19000 --spool "$ROOT/spool0"
env -i PATH="$PATH" "$FORGE" disposable-live-edge "$MAP" "$STATE" 19001 --spool "$ROOT/spool1"
```

For multiple host groups use [fleet enrollment](DISPOSABLE_FLEET.md)
from the beginning. Choose [rolling roots](OWNER_ROTATION.md) at enrollment
for multiple additions or to replace a fenced slot. On each edge place `--fleet FLEET_SHA256` before
`--spool DIR`. Collect reports from all enrolled roots at each barrier.

Prepare a third large store and leave it running in a separate shell.
Keep the printed pin. Both preparation and activation check the new
store's large profile and writable inventory.

```sh
mkdir "$ROOT/cas2"
env -i PATH="$PATH" "$FORGE" prepare-member --large "$ROOT/cas2" > "$ROOT/cas2.pin"
env -i PATH="$PATH" FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=1 \
    "$FORGE" "$ROOT/cas2" 19103
```

For the single control directory, run prepare once and inspect
`stage_sha256` and both owner counts in the result. The new count should
be three. Supply that digest for activation.

```sh
ADD="19103=$(cat "$ROOT/cas2.pin")"
env -i PATH="$PATH" "$FORGE" disposable-live-prepare "$MAP" "$STATE" "$ADD"
env -i PATH="$PATH" "$FORGE" disposable-live-activate "$MAP" "$STATE" "$STAGE_SHA256"
env -i PATH="$PATH" "$FORGE" disposable-live-status "$MAP" "$STATE"
env -i PATH="$PATH" "$FORGE" disposable-live-capacity "$MAP" "$STATE"
```

Keep every original volume in service. An append moves write
destinations without copying existing payloads. A key whose destination
changed may still exist only on the old disk. The edge can check the
eligible earlier placements on clean opening misses, under one deadline. Failed integrity checks and
interrupted replies stop the request. Each upload uses one destination
selected after verification. An upload still arriving at activation can
therefore finish on the new owner. A later upload of the same digest
can leave a copy on each placement.

Restart with the same control directory, map and edge arguments.
Follow the [recovery procedure](DISPOSABLE_GROWTH.md) for an interrupted
transition. Never fall back to a fixed edge or discard the control
directory after an append.

## Inspect space on the CAS owners

The fixed setup leaves inventory off. To get a complete capacity
report, start each dedicated CAS owner with the additional setting
`FORGE_LARGE_INVENTORY=1`. Keep its other flags unchanged. This
setting is independent of the HTTP dashboard (`FORGE_INVENTORY_PORT`).
For live edges use `disposable-live-capacity "$MAP" "$STATE" --require-writable`.
It follows the current write placement, including added owners after
activation. The following fixed command always samples **only the
original map**, even after an append.

```sh
env -i PATH="$PATH" "$FORGE" disposable-edge-capacity "$MAP" --require-writable
```

Without inventory or while an owner is offline, expect a partial
report and a failing exit status in this strict mode. The command
does not check action shard capacity or edge scratch space.

## Verify action outputs at the owners

Optionally enable `FORGE_LOCAL_VERIFY=1` on every dedicated CAS owner,
including earlier homes, added owners and replacements, before enabling
it on the edges. Keep the normal large owner and edge spool settings.
The edge requests a fresh typed digest-and-size proof for each file and
small sidecar without fetching their payloads. Tree expansion and action
publication still read bytes. Verified downloads retain the existing
spool rules. A confirmed opening miss may advance to an eligible
historical home. The attempts share one deadline. A wrong pin, corrupt
receipt or failed terminal status ends that proof. Preserve an owner’s
verifier when restarting or adding it to a live fleet.

## Limits and operating cost

Use SHA-256 and the default REAPI instance. The maximum blob is **128 MiB**
(134,217,728 bytes). The unary batch limit is **3 MiB aggregate per batch**.
Use identity-encoded ByteStream for larger blobs. Action publication and
hits verify the complete referenced output closure. Each file is at most
128 MiB. Distinct dependency bytes per action, including files and logs, are
capped at 192 MiB, with a separate 64 MiB combined stdout/stderr cap. A
serialized action record is at most 1 MiB, with at most 4,096 output files
and 4,096 distinct closure dependencies. Directory outputs also allow at
most 32 distinct Tree descriptors, 1 MiB total Tree bytes, and 4,096
expanded entries.

Budget **two files and 256 MiB of spool space per edge** and up to 256 MiB
of staging space per large CAS owner. The owner staging budget is two
128 MiB uploads. Include durable data, index and filesystem headroom as well.
An edge spool holds verified transfer data temporarily. A staged
upload can write and reread scratch on both the edge and the selected owner
before the owner commits. Lookups can read dependency bytes for verification
before the client downloads them. Measure those operations separately from
durable payload copies and completed device writes. Sharing a device across
roles combines their I/O, and page cache affects observed device counts.
See [large owner capacity and transfer cost](LARGE_OBJECTS.md#capacity-and-transfer-cost).

A rolling large roster can address up to 1,024 CAS slots. Above eight,
[prepare can retire historical read paths](OWNER_ROTATION.md#add-capacity).
One deadline covers at most two sequential owner attempts per digest. The action layout
stays fixed. While a replacement is prepared, the edge refuses writes
whose current destination is that slot, including uploads whose body
began on the previous route. Other slots retain their normal limits.
Regenerate unavailable outputs through the client after activation.
Fenced completion can leave a slot unavailable until a later rotation.

## Keep a large output for immediate download

Set `FORGE_DISPOSABLE_HANDOFF=1` on a large `disposable-edge` or
`disposable-live-edge`. The default is off. Use the same private
`--spool` directory and keep lookup and downloads on the same process.

```sh
env -i PATH="$PATH" FORGE_DISPOSABLE_HANDOFF=1 \
    "$FORGE" disposable-edge "$MAP" 19000 --spool "$ROOT/spool0"
```

A hit holds the complete verified closure for **five seconds from
publication**. It can include one payload above 16 MiB through 128 MiB,
plus up to 16 MiB of smaller payloads. The 32-digest limit includes
Tree records, files and logs. The large file occupies one of the
existing two scratch slots and counts toward their 256 MiB total.
Buffered companions use the same 64 MiB process budget as a standard
handoff. The 256 process reservations include the large file.

During the window, matching full or ranged ByteStream reads can use
the retained file. Valid batch reads can use the small companions and
the existing 3 MiB unary limit applies. A download that has started
can finish under its ordinary deadline. An in-flight read keeps its
scratch charge until the last response slice is released. A later hit
can renew the window only after fresh proof from the current owners.
After expiry, a new read follows the ordinary path. Different edges
and restarted processes have independent empty windows.

A lookup that cannot retain its complete closure returns a miss after
checking its owners. Wrong pins, bad bytes and malformed replies
continue to fail. Keeping one large file can leave only one scratch
slot for foreground traffic. Slow readers and a second distinct
large output can increase misses. The first capture writes the full
payload to scratch as part of the existing proof stream. A later
download reads authenticated scratch blocks. If owner-local verification
is enabled, the first capture needs bytes even when a compact proof
would otherwise suffice. Keep scratch accounting separate from owner
transfer bytes and physical device I/O.

## Rejoin and cold reopen

A confirmed missing dependency or opening owner disconnect can yield a
cache miss. An upload still requires its assigned owner to acknowledge.
Wrong pins, bad bytes, malformed replies, timeouts, and failures after
positive evidence remain errors. A later output download can still fail
when the lookup had no active handoff or when the window is no longer
available to that download.

For a temporary outage, restart the original owner from the same directory
with the same port, flags and pin. For a cold reopen, stop the edges, then
the stores. Restart the same CAS and action listeners, then the edges with
the same map and spool paths. Repeat only the listener commands. Keep the
map and the enrolled identities together. With rolling roots, start only
the current owners on reopen. Preserve the active head and use the original
root and spool paths. To replace a permanently lost disk, follow the
[rolling replacement procedure](OWNER_ROTATION.md). For fixed and ordinary
live layouts, a permanent loss requires a fresh layout. An append keeps
old placement readable and moves future writes for selected keys. It
does not recover missing bytes.

A bound listener is a startup signal. To qualify a deployment, publish a
large output through one edge, read the action and compare the full output
bytes through the other, then repeat the read after a cold reopen. Exercise
loss and return of the original owner separately. Record misses, refused
writes and interrupted downloads alongside successful builds. A loopback
run measures that setup and workload. It provides no independent host-loss
or fleet-wide device-cost evidence.
