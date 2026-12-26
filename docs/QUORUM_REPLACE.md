# Replace a permanently lost team owner volume

This procedure covers the [Linux loopback team cache](TEAM_CACHE.md)
with an enrolled two-acknowledgement catalog and dedicated standard owners.
It replaces one lost volume at the original owner port. Group order, weights,
digest-to-group assignments, the client endpoint and the original bootstrap
file stay fixed. Use ordinary strict reopen for an available original
volume. This procedure covers one lost slot and does not qualify recovery
from a second loss or a host failure.

## Establish the current placement

Use replacement-aware binaries for both pool workers, standalone routers
and operator commands before changing the route. The first replacement
writes v2 when turnover is disabled. After
[turnover activation](QUORUM_TURNOVER.md#before-enabling), use v3-capable
binaries. Replacement records the new pin inside v3 and preserves the
receipt serial. Keep a reachable majority of the original voters, both
survivors in the affected triple and the original `quorum.conf`.
The source installer's `./team-cache start` reopens an existing matching
installation. It refuses to replace an installed executable, kit or unit
that differs from the checkout. If the installed binary predates
`quorum-replace`, stop here until a compatible upgrade is arranged. Keep
the existing state root, its bootstrap and the original voters.

The examples use team owner unit 2 on port 19102. The kit supports units
1 through 6. Choose `N` for the lost unit, then confirm its port occurs
in the ordered groups reported by status. Units 4 through 6 require the
already provisioned second triple. Run each block in the same shell.

```sh
ROOT=$HOME/.local/state/forge-team-cache
BIN=$HOME/.local/bin
CONFIG=$ROOT/quorum.conf
N=2
PORT=$((19100 + N))
UNIT=forge-team-owner@$N.service
OWNER_DIR=$ROOT/owner-$N
```

If the team is stopped, start the original backend to reopen the pinned
voters and owners. For a committed second triple, start the existing extra
target too. The lost owner can still report a strict-open failure. Keep
the healthy owners and original voters running.

```sh
systemctl --user start forge-team-backend.target
# Run only if the catalog already includes the second triple.
systemctl --user start forge-team-extra.target
```

```sh
env -i PATH="$BIN" LC_ALL=C FORGE_MIRROR_ACKS=2 forge-service quorum-status "$CONFIG"
```

Record the active `generation` as `GENERATION` and save the ordered
`groups`. If status reports `copying` or `rebuilding`, resolve that
transition first. A nonempty `marked_receipts` also blocks replacement.
Resolve the mark through the turnover procedure before continuing.
Existing repair tickets do not prevent replacement.
Use the single `quorum-status` object for the current catalog state.
An `active` state does not establish owner health. The source installer's
`./team-cache status` checks the pool and runs the installed kit's full
check. It can exit nonzero during the outage and can report several JSON
objects. Use the commands below individually for recovery decisions.
Do not bootstrap, re-enroll or seed the existing cache.

```sh
env -i PATH="$BIN" LC_ALL=C FORGE_MIRROR_ACKS=2 forge-service \
  quorum-capacity "$CONFIG"
```

Check `replacement_history.remaining` before retiring a disk. The catalog
keeps each retired identity to prevent reuse. It permits 32 replacements
in total across **all** groups, including the current rebuild. Rebuilding
the selected member again with the same pin consumes no additional slot.
A full history refuses new replacements. It still permits normal service,
repair, finishing the current rebuild and storage expansion when eligible.
There is no in-place history reset. Keep the catalog and original bootstrap.
If no slots remain, additional recovery requires a separately qualified
migration to a fresh cache.

Find the owner at `PORT` in `groups[g].owners[s]` and take its
`expected_member` as `OLD_PIN`. Here `g` and `s` are the zero-based
group and member positions. Record `3*g+s` as the expected
`rebuilding_slot`. Use the current catalog pin even if the original
bootstrap or a previous provisioning record lists a different one.
Save the report and its exit status. Require
it to match the generation and CONFIG `revision` observed in status. The
command can return a JSON report with exit 1 when an owner cannot be
sampled. The lost owner's
`expected_member` comes from the authoritative placement and remains
usable in that report. Stop if the command returns no report or if the
generation, revision or port does not match. Both pin arguments are
exactly 64 lowercase hexadecimal digits.

## Provision and start the new owner

1. Stop the selected unit. Confirm it has no running service process or
   queued job and `ss` reports no listener on its port. Keep the retired
   disk out of service. Arrange a new
   persistent volume with the usual team owner space and quotas. Preserve
   the old data and any surviving files. Make the usual `owner-N` path
   available for the fresh private store, with its parent already on the
   intended volume. For a new volume mounted directly at that path, use
   its verified empty, user-owned mode-0700 directory and omit the
   `mkdir`. The team wrapper refuses symlinks there.
2. Create and provision the fresh standard store as the service user.
   Record the printed pin as `NEW_PIN` in the recovery record with the
   path and port. Record the exact command arguments before starting.

```sh
systemctl --user stop "$UNIT"
systemctl --user show "$UNIT" -p ActiveState -p MainPID -p ControlPID -p Job
ss -H -ltn "sport = :$PORT"
```

```sh
mkdir -m 700 "$OWNER_DIR" &&
  env -i PATH="$BIN" LC_ALL=C forge-service prepare-member "$OWNER_DIR"
```

3. Start only the replacement owner through the existing strict team
   unit. It uses `FORGE_REQUIRE_EXISTING_STORE=1` and opens the prepared
   store at its existing port. This targeted start also reopens a
   previously prepared candidate after a temporary outage. Verify that
   the unit is active and the journal for its current invocation reports
   `127.0.0.1:PORT`. Ensure
   both surviving owners are serving their pinned stores. The start
   command for the catalog checks all three identities before installing
   the new pin. A health probe still uses the old pin until the catalog
   changes, so the candidate can be listening while the slot reports
   unavailable.

```sh
systemctl --user reset-failed "$UNIT"
systemctl --user start "$UNIT"
INVOCATION=$(systemctl --user show "$UNIT" -p InvocationID --value)
journalctl --user -u "$UNIT" "_SYSTEMD_INVOCATION_ID=$INVOCATION" -n 30 -o cat
systemctl --user is-active "$UNIT"
```

If the pool was already stopped, start `forge-team-pool.service` after the
healthy backend roles and candidate are ready. The source installer's
`start` may report an incomplete final check while the catalog still
expects the old pin. Use the targeted unit and the original bootstrap
throughout this recovery. Keep the running pool and healthy owner units in
place during an online replacement.

## Start replacement

Keep the candidate and both survivors online. Run the operator command
with the **pre-change** generation and with no other operator mutation
in progress.

```sh
env -i PATH="$BIN" LC_ALL=C FORGE_MIRROR_ACKS=2 forge-service \
  quorum-replace "$CONFIG" "$GENERATION" "$PORT" "$OLD_PIN" "$NEW_PIN"
```

Once installed, the new pin is authoritative immediately and generation
advances by one. The worker verifies affected catalog receipts and fills
missing copies from verified surviving bytes. Foreground requests continue
under the two-copy policy with durable repair tickets for degraded
publications. Expect some RPCs to fail while the topology changes or if
metadata or owner capacity is unavailable. The switch is roll-forward.
Keep the retired owner stopped if its disk returns. Append and a second
replacement wait for this rebuild to complete.

## Resume an interrupted rebuild

Read status during the command or after any uncertain result. Set
`BIN` and `CONFIG` as above if using a separate shell.

```sh
env -i PATH="$BIN" LC_ALL=C FORGE_MIRROR_ACKS=2 forge-service quorum-status "$CONFIG"
```

| Status | Operator action |
| --- | --- |
| `rebuilding` at the expected new generation | Check that `rebuilding_slot` is the expected zero-based slot in the flattened ordered `groups` list. Keep the new pin and candidate volume. |
| `active` at the expected new generation | Check the installed pin and remaining repairs in the completion checks below. |
| `active` at the original generation | The expected replacement has not installed. Confirm that no original invocation can still publish and diagnose its failure before retrying the same intended operation. |
| Unexpected generation or slot, or no valid status | Pause mutations and restore catalog access or reconcile with the recorded operation. |

If the candidate is temporarily down, bring up **the same prepared
volume** at the same port under strict reopen by starting only its unit
as above. Skip provisioning when the candidate was already prepared.
Confirm that the capacity
report's `expected_member` for that port equals `NEW_PIN`. Correct
capacity or owner availability before resuming. Stop the previous rebuild
worker and prevent it from restarting before takeover. Reread status. Set
`REBUILD_GENERATION` to the **post-change** generation and
`WORKER_REVISION` to the exact current `worker_revision`. Use `0`
only when status reports `null` and there is no worker claim. The
worker revision is separate from the CONFIG `revision`.

```sh
env -i PATH="$BIN" LC_ALL=C FORGE_MIRROR_ACKS=2 forge-service \
  quorum-rebuild "$CONFIG" "$REBUILD_GENERATION" "$PORT" "$NEW_PIN" "$WORKER_REVISION"
```

A takeover starts verification from the beginning and reuses verified
copies already present. A stale generation, wrong pin or stale worker
revision requires a fresh status read. Use the rebuild command after the
pin changes. Append abort and resume operate on a different transition.

## Verify completion

Check status for `active`, the expected new generation, the original
ordered groups and no active rebuilding slot or worker claim.
Confirm that the capacity report still pins `PORT` to `NEW_PIN`.
Rebuild completion preserves repair tickets. Check the reported
`repairs` separately and let the running pool drain them against the
current pins. A later append still requires a zero repair count.

Run the installed team kit's `check` to confirm owner identity and capacity.

```sh
"$HOME/.local/libexec/forge-team-cache" "$ROOT" "$BIN" check
```

Read back known acknowledged blobs and actions through the original client
endpoint. If using a disposable fixture with a known payload ledger,
verify the exact bytes directly on the three assigned owners as well.
Use the independent readback for replica bytes and health probes for owner
identity and reachability. Keep the status, worker output, pins and
readback with the recovery record. These checks cover the team loopback
deployment.
