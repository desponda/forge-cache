# Fixed-roster disposable cache for large outputs

Use this opt-in Linux profile for a trusted loopback cache with one durable
CAS copy per digest. A fixed map assigns each blob to one CAS owner and each
action record to one action store. Use fresh stores and a fresh map for
this profile. Standard layouts and the live growth commands use their own
profiles.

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
large inventory and local verification unset. The map checks each large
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

Start each action store and edge in its own shell. Give each edge a separate,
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

## Inspect space on the CAS owners

The setup above leaves inventory off. To get a complete capacity
report, start each dedicated CAS owner with the additional setting
`FORGE_LARGE_INVENTORY=1`. Keep its other flags unchanged. This
setting is independent of the HTTP dashboard (`FORGE_INVENTORY_PORT`).
Use the saved map to inspect the CAS owners in slot order.

```sh
env -i PATH="$PATH" "$FORGE" disposable-edge-capacity "$MAP" --require-writable
```

Without inventory or while an owner is offline, expect a partial
report and a failing exit status in this strict mode. The command
does not check action shard capacity or edge scratch space.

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

## Rejoin and cold reopen

A confirmed missing dependency or opening owner disconnect can yield a
cache miss. An upload still requires its assigned owner to acknowledge.
Wrong pins, bad bytes, malformed replies, timeouts, and failures after
positive evidence remain errors. An owner can disappear after a successful
action lookup, so a later output download can still fail.

For a temporary outage, restart the original owner from the same directory
with the same port, flags and pin. For a cold reopen, stop the edges, then
the stores. Restart the same CAS and action listeners, then the edges with
the same map and spool paths. Repeat only the listener commands. Keep the
map, original stores and slot order together. If a store is permanently
lost, stop the deployment and provision a new layout on fresh stores.
There is no live expansion, repair copy or replacement enrollment for
this profile.

A bound listener is a startup signal. To qualify a deployment, publish a
large output through one edge, read the action and compare the full output
bytes through the other, then repeat the read after a cold reopen. Exercise
loss and return of the original owner separately. Record misses, refused
writes and interrupted downloads alongside successful builds. A loopback
run measures that setup and workload. It provides no independent host-loss
or fleet-wide device-cost evidence.
