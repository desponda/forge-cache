# Replace a permanently lost team owner volume

This procedure replaces one lost volume at its original owner port in
an enrolled two-acknowledgement catalog. Use the steps below for the
[installed standard team cache](TEAM_CACHE.md). For dedicated large
owners, follow [replace a large owner](#replace-a-large-owner). Group order,
weights, digest-to-group assignments, the client endpoint and the original
bootstrap file stay fixed. Use ordinary strict reopen for an available original
volume. This procedure covers one lost slot and does not qualify recovery
from a second loss or a host failure.

## When a local disk disappears

Treat instance storage as replaceable cache space. Keep the bootstrap,
catalog voter data and recovery records on independent persistent storage.
Losing a router's scratch files can interrupt its current requests. Losing
an owner's files requires a new identity and a rebuild. A second disk in
the same machine shares its failure domain.

| What the service sees | Operator action |
| --- | --- |
| Original volume, expected identity and intact store | Strictly reopen that volume. Drain outstanding repairs and check all assigned copies. |
| Absent mount or unexpected filesystem | Keep the owner stopped. Verify the device and mount independently. A directory on the root filesystem can have the same name. |
| Confirmed permanent loss, empty replacement | Fence the previous process, verify the two survivors and select a fresh identity with the procedure below. Keep the old disk offline if it returns. |
| Another missing owner in the same group or no catalog majority | Stop the replacement. The single-loss procedure cannot establish recovery in this state. |

Keep strict reopen enabled on ordinary restarts. Never provision a volume
automatically just because the expected path looks empty. Reserve capacity
for replacement before accepting traffic. The cluster-wide replacement
history below limits how often a catalog can tolerate permanent turnover.

A local Linux filesystem can host an owner on an NVMe device. The service
does not select devices, verify physical separation or provision hosts.
The [qualification plan](decisions/0030-replaceable-data-volumes.md)
separates the loopback evidence from the independent-machine trial.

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
KIT=$HOME/.local/libexec/forge-team-cache
```

With the [opt-in data mount](TEAM_CACHE.md#require-an-installed-data-mount),
verify the original team mount before deciding which owner can be
replaced. If that shared volume is gone, recover the team volume first.
The guarded procedure replaces one store in an intact enrolled mount.
It cannot attach a separate filesystem at `owner-N`.

```sh
"$KIT" "$ROOT" "$BIN" volume-check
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
   persistent backing with the usual team owner space and quotas.
   Preserve the old data and any surviving files. The guarded procedure
   requires the fixed `owner-N` path to be absent within the enrolled
   filesystem. On a team without the mount policy, a new volume mounted
   directly at `owner-N` can use its verified empty, user-owned mode-0700
   directory. The team wrapper refuses symlinks there.
2. Create and provision the fresh standard store as the service user.
   Record the printed pin as `NEW_PIN` in the recovery record with the
   path and port. Record the exact command arguments before starting.

```sh
systemctl --user stop "$UNIT"
systemctl --user show "$UNIT" -p ActiveState -p MainPID -p ControlPID -p Job
ss -H -ltn "sport = :$PORT"
```

For a team with the mount policy, use the guarded kit command. It
reverifies and pins the original volume, checks that the fixed port is
free, and creates a new directory only at the selected slot. It prints a
pin after durable preparation and leaves catalog placement unchanged.
If preparation fails after creating files, preserve the directory for
diagnosis. Keep the selected unit stopped until preparation succeeds.

```sh
"$KIT" "$ROOT" "$BIN" volume-check &&
  "$KIT" "$ROOT" "$BIN" prepare-replacement "$N"
```

On a team installed without the mount policy, use the original standard
provisioning command. If the verified empty volume is mounted directly at
`owner-N`, run only the second command.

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

## Replace a large owner

Use this procedure with the [direct shared large profile](LARGE_TEAM.md),
an active two-acknowledgement placement, and a binary with shared large
rebuild support. It covers an original or previously appended owner at
its existing port. Keep the original bootstrap, voter state, group order
and weights. Use replacement-aware readers for all routers, pool workers
and operator commands before changing placement. The first large
replacement installs a `forge-catalog-routes-v2` CONFIG record with
large-profile member seals. Older large readers that only understand v1
cannot read that placement, even after the rebuild finishes. The
`forge-catalog-config-2L` bootstrap file is unchanged. Turnover is a
separate standard-profile feature.

Use your absolute `FORGE` and `CONFIG` paths. Read the current placement
and the enrolled pins directly. A missing owner can make the capacity
command return a partial report and a nonzero exit code. Confirm which
owner is missing before proceeding.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 "$FORGE" quorum-status "$CONFIG"
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 "$FORGE" quorum-capacity "$CONFIG"
```

Record the current generation as `GENERATION`, the lost owner's
`PORT` and `OLD_PIN` from the pinned capacity report, and the zero-based
flattened slot. Require spare replacement history, both surviving owners
in that group and an original voter majority. Resolve a pending append or
an existing rebuild before starting another. Keep the existing routers
running and use the direct owner commands below.

Stop the retired owner and confirm its listener is gone. Keep its volume
out of service. On the intended new volume, set `OWNER_DIR` to an empty
private directory owned by the service user. Use the deployment's normal
large owner quotas and start only the new owner at `PORT` in its own
terminal. With default quotas the command is:

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_LARGE_BLOBS=1 \
  FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  "$FORGE" "$OWNER_DIR" "$PORT"
```

Allow only the recovery workflow to use the candidate until selection.
If the serving routers or pool use `FORGE_LOCAL_VERIFY=1`, add it to the
candidate owner before starting it and keep it set on strict reopen.
Obtain `NEW_PIN` from the candidate's direct REAPI
`Capabilities/GetCapabilities` response, using the default instance.
For example, with an already installed `grpcurl` and the checkout's
protobuf sources, run from the checkout:

```sh
grpcurl -plaintext -v -max-time 5 -import-path proto \
  -proto build/bazel/remote/execution/v2/remote_execution.proto \
  -d '{}' "127.0.0.1:$PORT" \
  build.bazel.remote.execution.v2.Capabilities/GetCapabilities
```

Record exactly one `x-forge-large-replica-v1` response header with a
nonzero 64-digit lowercase value, no standard replica header, and a
`maxCasBlobSizeBytes` of 134217728. Pass the **raw** old and new identities
to the CLI. Direct pinned owner requests use
`x-forge-static-replica-v1: large-v1.<pin>` and pinned large inventory
requests also use `x-forge-large-inventory-v1: 1`. Before publishing the
new pin, the coordinator verifies all three affected endpoints and
requires the candidate's payload, reservations, action bytes and
inventory usage to be empty. An inventory request that reports a busy
store or capacity pressure can retry four times on the same pinned channel
within the original two-second sampling window. Identity and response
errors stop the check. A standalone capacity report still surfaces a busy
owner immediately. On failure, check status before resuming.

Set `REBUILD_SPOOL` to a dedicated, existing, empty canonical absolute
directory with mode 0700. Keep it separate from owner stores, the
bootstrap, both router scratch directories and any append coordinator.
For a supervised pool, leave both `worker-0` and `worker-1` dedicated to
that pool. The coordinator leases its own directory exclusively and can
reserve one anonymous file up to 128 MiB. Leave separate space for owner
staging, durable copies, indexes and filesystem headroom.
Keep `FORGE_LOCAL_VERIFY` unset on the coordinator. The scratch
filesystem must support `O_TMPFILE` and read-only reopen through
`/proc/self/fd`.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_CLUSTER_SPOOL_DIR="$REBUILD_SPOOL" "$FORGE" \
  quorum-replace "$CONFIG" "$GENERATION" "$PORT" "$OLD_PIN" "$NEW_PIN"
```

Selection advances the generation and installs the new pin immediately.
The worker verifies the affected group's receipts and uses verified
surviving bytes to fill missing copies. Record the completion line
`state=active generation=... covered=... scanned=... verified=... logical_bytes=...`.
The replacement does not change the two-acknowledgement policy or the
three-copy action publication requirement.

The replacement has two large upload slots. Both can be occupied by
automatic repairs of the same file. If staging is busy for a file over
16 MiB, the worker checks the selected owner again after 100, 200, 400,
800, 1600 and 3200 ms, stopping at the first verified copy or read error.
Only a missing file permits another check. The checks share the original
eight-second readback budget. No extra upload is sent. If the file stays
missing or the budget expires, inspect the owner's load and follow the
resume procedure below. Leave the selected volume in place.

After an interruption, stop and reap the previous coordinator and
[reread status](#resume-an-interrupted-rebuild). If the candidate went
down, restart the **same volume** at the same port with both large flags
still enabled and `FORGE_REQUIRE_EXISTING_STORE=1`. Confirm the catalog's
slot and new pin before resuming. If selection has already published,
invoke `quorum-rebuild` with the **post-selection** generation and exact
current `worker_revision`. Pass `0` only if status shows `null` and no
claim exists. Keep the original quota settings. A resume takes a new cut
and can reuse copies it verifies on the partly populated candidate.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_CLUSTER_SPOOL_DIR="$REBUILD_SPOOL" "$FORGE" \
  quorum-rebuild "$CONFIG" "$REBUILD_GENERATION" "$PORT" "$NEW_PIN" "$WORKER_REVISION"
```

Use the [completion checks](#verify-completion) with the large profile's
direct `quorum-status`, `quorum-health` and `quorum-capacity` commands.
Check that the new pin survives a strict reopen. Verify known outputs
through the client endpoint and verify representative large bytes directly
against the assigned owner pins. Check durable repair debt independently
of rebuild completion.

### Exercise original and appended slots

The opt-in Linux fixture starts three real local voters and disposable
owner volumes. The original-slot case kills an owner after a metadata-only
hit, takes the volume offline and downloads both outputs. A second router
checks the action and the fixture compares the catalog before and after
the reads. Strict startup must refuse both a missing directory and an empty
directory at the original path. It then exercises interrupted rebuild,
takeover, the retired pin fence and strict reopen. Its appended-slot case first
activates an append, then replaces an owner in that group at the original
port and checks unchanged receipts and exact output bytes. Use matching
trusted absolute paths to `etcd` and `etcdctl` and at least 1 GiB free on
private scratch that supports anonymous files.

```sh
FORGE_TEST_QUORUM_LARGE_REBUILD=1 FORGE_TEST_ETCD="$ETCD" \
  FORGE_TEST_ETCDCTL="$ETCDCTL" cargo test --locked --offline -j1 \
  --manifest-path native/service/Cargo.toml --test quorum_large_rebuild \
  -- --ignored --test-threads=1
```

These fixtures exercise process and volume replacement on loopback.
Independent-host recovery requires separate evidence.
