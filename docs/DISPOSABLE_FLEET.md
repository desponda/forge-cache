# Bind disposable edges into a fleet

Add CAS owners while two to eight groups of frontends keep serving.
Each group shares one private, durable Linux state directory on its host.
All groups use **the same** CAS and action stores. The storage process
owns its disk. Never mount that disk or another host's control directory
as a substitute for forwarding traffic.

For [large outputs](DISPOSABLE_LARGE.md#add-capacity-while-serving),
use the same large layout on every root. Each live edge needs a private
`--spool DIR` after the fleet pin. All added stores must expose the
large inventory service on their regular owner ports.

This is a trusted operator workflow. Arrange private forwarding so every
frontend reaches each pinned store at the same loopback port. The service
listens on loopback. You transfer the reports between hosts. They check
placement and membership consistency and assume trusted provenance.

Read [the base one-copy setup](DISPOSABLE_CACHE.md#independent-action-shards)
first. Prepare each store once. Install the same byte-for-byte layout
on every frontend host. Keep the action roster and map unchanged for the fleet.
Choose a private, durable local control path on each root. Keep transferred
receipts outside these paths.

This profile adds capacity once. To grow repeatedly or replace CAS disks,
choose [rolling roots](OWNER_ROTATION.md) before enrollment. The
profiles use distinct root formats and reports.

## Initialize and bind every root

Run the initializer once on each root with the same fleet count. Use a new
state path. It prints only that root's lowercase 64-hex `root_id`. Save and
transfer each ID unchanged. Binding is irreversible, so verify the complete
membership before binding. The list must contain exactly the fleet's distinct
nonzero IDs, including the local root. Binding sorts the IDs. Binding the
same membership again returns the same digest. A change is refused.

Host A

```sh
set -eu
umask 077
FORGE=/absolute/path/to/forge-service
FILE="$HOME/forge-action-shards/layout"
ROOT="$HOME/forge-fleet-state"
RECEIPTS="$HOME/forge-fleet-receipts"
mkdir -m 700 "$RECEIPTS"
ROOT_ID_A=$("$FORGE" disposable-live-init "$FILE" "$ROOT" --fleet 2)
printf '%s\n' "$ROOT_ID_A" > "$RECEIPTS/a-root-id"
```

Host B

```sh
set -eu
umask 077
FORGE=/absolute/path/to/forge-service
FILE="$HOME/forge-action-shards/layout"
ROOT="$HOME/forge-fleet-state"
RECEIPTS="$HOME/forge-fleet-receipts"
mkdir -m 700 "$RECEIPTS"
ROOT_ID_B=$("$FORGE" disposable-live-init "$FILE" "$ROOT" --fleet 2)
printf '%s\n' "$ROOT_ID_B" > "$RECEIPTS/b-root-id"
```

If an initializer reply was lost, recover the ID on that host using the
same map and surviving state directory. This works before or after binding
and confirms durability without changing the records. A missing, damaged
or foreign identity is refused. Preserve the state directory if recovery
fails.

```sh
"$FORGE" disposable-live-id "$FILE" "$ROOT"
```

Transfer both ID files to each host. Run the following on both.

```sh
ROOT_ID_A=$(cat "$RECEIPTS/a-root-id")
ROOT_ID_B=$(cat "$RECEIPTS/b-root-id")
ROOT_IDS="$ROOT_ID_A,$ROOT_ID_B"
FLEET_SHA256=$("$FORGE" disposable-live-bind "$FILE" "$ROOT" "$ROOT_IDS")
printf '%s\n' "$FLEET_SHA256"
```

Compare the printed digests. Keep the expected fleet digest with the
launch configuration, independently of the state volume. Stop if either
host reports a different value. Bind every root before starting an edge.

## Start local edges

Start each edge with its local `FILE` and `ROOT`, the same listener port, and
the recorded fleet digest. Run this in a separate shell with the same
variables, or configure your process manager to invoke it.

```sh
"$FORGE" disposable-live-edge "$FILE" "$ROOT" 19000 \
  --fleet "$FLEET_SHA256"
```

Repeat on each root. Keep the existing stores and original CAS placement
available. A port announcement is not a fleet-wide readiness check. Cold
restart with the original `FILE`, `ROOT`, and fleet digest. Never initialize
a replacement root to stand in for lost durable state.

## Prepare all roots before activation

Add the same ordered `PORT=PIN` candidates on every root. Capture each
prepare command's one-line stdout unchanged in a new private file outside the
state directory. Do not activate until every root has prepared the same
stage.

Host A

```sh
ADDITIONS=19103=replace-with-lowercase-owner-pin
"$FORGE" disposable-live-prepare "$FILE" "$ROOT" "$ADDITIONS" \
  > "$RECEIPTS/a-prepared.json"
```

Host B runs the same command with the same ordered additions and saves
`b-prepared.json`. Transfer the untouched file to A. Compare
`stage_sha256`, `original_owners`, `target_owners`, and `moved_buckets` in the
two reports. Each report also identifies its `root_id` and `fleet_sha256`.

## Activate forward, one root at a time

Activation requires exactly one unchanged status or prepare receipt per
enrolled root, in any order. Every receipt must describe the same stage and
plan. Start with all prepared reports. Keep each output as an unedited,
one-line file. Run this on A.

```sh
STAGE_SHA256=copy-the-stage-sha256-from-the-prepared-reports
"$FORGE" disposable-live-activate "$FILE" "$ROOT" "$STAGE_SHA256" \
  "$RECEIPTS/a-prepared.json" "$RECEIPTS/b-prepared.json" \
  > "$RECEIPTS/a-active.json"
```

Transfer the unchanged `a-active.json` to B. Then activate B with A's active
receipt and B's prepared receipt. Set the same stage digest on B.

```sh
"$FORGE" disposable-live-activate "$FILE" "$ROOT" "$STAGE_SHA256" \
  "$RECEIPTS/a-active.json" "$RECEIPTS/b-prepared.json" \
  > "$RECEIPTS/b-active.json"
```

An active receipt counts toward activation on the remaining roots. If a
command errors or its response is lost, inspect status on every root and
preserve all receipts. Do not reinitialize, change membership, edit a receipt,
or start another stage. Continue only when each root's exact current report
shows the same stage and plan. Activation is forward-only. Do not roll one
root back after another has activated.

After all roots are active, capture a fresh status receipt locally on each
root. Transfer the unchanged files between operators. Run verify on both
roots. It checks that every receipt is active and does not mutate state.

Host A

```sh
"$FORGE" disposable-live-status "$FILE" "$ROOT" \
  > "$RECEIPTS/a-active-final.json"
```

Host B saves its own status as `b-active-final.json`. Run read-only verify on
each root with exactly one active receipt per member:

```sh
"$FORGE" disposable-live-verify "$FILE" "$ROOT" "$STAGE_SHA256" \
  "$RECEIPTS/a-active-final.json" "$RECEIPTS/b-active-final.json"
```

Keep base and added owner stores provisioned. Prepared roots still write to
the base. Active roots write to the final placement and may fall back to the
base for moved reads. If a host disappears before it has prepared, leave the other frontends
serving and wait for its original control state. Never restore an older
copy of a root, clone a root, or remove a stage to recover a host. An
old snapshot could still have the correct fleet ID and lack the latest
routes. Permanent loss blocks promotion. Isolate that host and plan a
new installation. The verifier checks the supplied records. It cannot
prove that an operator included every frontend or that any is online.
