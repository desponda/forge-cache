# Replace an unavailable local mirror while serving

Use one replacement-capable build for the authority, owners and command
line tools through strict recovery, including after a lost reply.

Replace one unavailable standard owner in a three-owner group behind an
explicit Linux loopback `cluster` authority with `FORGE_MIRROR_ACKS=2`.
Use append-only, externally managed standard owners with
`FORGE_PREFILL_SOURCE=1` for pinned inventory. Disable RAM on the authority
and forwarding frontends (`FORGE_FRONTEND_RAM_BYTES=0`), leave
`FORGE_CLUSTER_SPOOL_DIR` unset and set `FORGE_EDGE_REPAIR=0`. Send client
traffic through the authority or ordinary forwarding frontends. Dedicated
large or chunk-mapping owners, quorum, direct-routing edges, retention,
concurrent placement changes and offline maintenance are outside this
procedure.

## Decide whether to restore or replace

Stop the unavailable owner and disable its automatic restart. Confirm
the process has exited and that its volume and port are under your
supervisor's control. If the intact original volume can return and no
replacement has begun, strictly reopen it at its original port with
the original settings and `FORGE_REQUIRE_EXISTING_STORE=1`. Let the
two-ack authority finish repair and verify known bytes on all three
owners. If a replacement is already active, follow
[abort and restore](#abort-and-restore-the-original) before binding the
original. [Volume and mount checks](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store)

Choose replacement if the original owner will stay offline. Preserve
its volume and logs. Run preflight before beginning an attempt, while
the authority is serving and the selected owner port refuses connections.
Run control commands on the authority host, in its network namespace and
under its effective user. Record the ordered triples, committed
`GENERATION`, `AUTHORITY_PORT`, `OWNER_PORT` and the verified volume paths.

```sh
forge-service inspect-cluster "$ACTION_DIR"
forge-service replacement-preflight "$ACTION_DIR" "$AUTHORITY_PORT" \
  "$GENERATION" "$OWNER_PORT" 128 start
```

Check the generation, missing port and both survivor ports. Repeat with
`next_cursor` in place of `start` until it is `done`. Stale membership,
a listening retiring port or a missing or wrong-pin survivor requires
investigation. `observed.logical_bytes` counts the observed union once
per digest and `disagreement_rows` counts rows found on only one survivor.
Allow room for candidate payloads, index growth and repairs to either
survivor. These live pages estimate scope. They cannot certify payload
integrity, physical allocation, coverage across changing pages or data
held only by the unavailable owner.

## Prepare and fence the same-port candidate

Use a separate volume. Verify its mount and prepare an empty, private
directory owned by the service account with mode 0700. Run as that user
with `/proc` available and no `FORGE_*` environment settings. The
command does not bind a port or change the running cluster.

```sh
CANDIDATE_HEX=$(forge-service prepare-member "$CANDIDATE_DIR") || exit 1
```

Keep the 64 lowercase hex characters it prints. If you lose the output,
retry on the same unused volume. A complete empty standard owner with
its identity already committed returns the same identity. An incomplete
pair, a busy volume, a payload tail, existing data, unexpected files or
a different storage profile can cause refusal. Inspect the volume before
proceeding. Do not remove files to force a retry. Once the volume is in
use, retain the original preparation receipt.

Keep the target port vacant. Use
`ATTEMPT=1` for the first attempt on this authority. Each fresh attempt
uses the next consecutive ID after the last resolved attempt and a new
candidate identity. Abandonment consumes that identity. The history is
capped at 4,096 attempts. Record `GENERATION`, `ATTEMPT`, `OWNER_PORT` and
`CANDIDATE_HEX` together before running the command. Use those same
values for every operation and retry on the attempt, even after the
committed generation advances.

```sh
forge-service replace-live "$ACTION_DIR" begin "$GENERATION" "$ATTEMPT" "$OWNER_PORT" "$CANDIDATE_HEX"
```

Require exit zero and `state=masked` with the expected operation and
predecessor generation. The authority records the intent in a membership
envelope and the action database, installs the mask and closes the retired
transport to new work. The receipt confirms drain of the old owner channel
and outstanding predecessor work. If the reply is lost or drain times out,
keep the port vacant and retry the exact `begin`. Keep the old owner stopped.

The REAPI listener stays up. New requests use the masked route, including
requests on established client connections. In the affected group, writes
need two exact durable acknowledgements from the pinned survivors and a
recorded repair obligation. A second unavailable owner can cause refusals.

## Copy, publish and audit

After `state=masked`, strictly reopen the candidate at the original owner
port with the intended limits. Set `FORGE_LOCAL_VERIFY=1` on the
candidate if the authority uses owner-local verification.

```sh
FORGE_PREFILL_SOURCE=1 FORGE_REQUIRE_EXISTING_STORE=1 \
  forge-service "$CANDIDATE_DIR" "$OWNER_PORT"
```

In a separate session, submit the same attempt to the running authority.

```sh
forge-service replace-live "$ACTION_DIR" resume "$GENERATION" "$ATTEMPT" "$OWNER_PORT" "$CANDIDATE_HEX"
```

Keep `resume` connected through the walk. The copy worker scans at most
eight inventory rows and charges at most 32 MiB of assigned payload in
one 30-second page. It paces seven logical transfers per byte at 32 MiB/s
including copies that already exist. These charges are a scheduling bound.
Measure actual network and disk I/O separately. A backlog or a large group
can take hours. A successful inventory page, checked debt item, action or
newly verified dependency renews a 120-second progress deadline. A stalled
walk fails without publishing. Earlier RPC and page limits still apply.

The bridge sends affected CAS
writes to the candidate first, then requires both survivor acknowledgements
and durable repair debt before replying. This covers keys inserted behind
the inventory cursor. Public reads continue through the masked route
until cutover.

New action updates touching the group verify their affected output
dependencies on all three successor owners and record those obligations
before committing the action. With [directory outputs](DIRECTORY_OUTPUTS.md)
enabled on the writing authority, this includes the exact Tree descriptor
and all nested file blobs assigned to the replaced group, even if the
descriptor routes to another group. A missing nested leaf on the candidate
can refuse an action update while the previous result remains readable.
A compatible authority can read stored Tree actions with new directory
publication disabled.

The authority checks survivor inventory, durable debt and stored action
dependencies before publication, then drains admitted bridge mutations.
Wrong identities, missing verifiable bytes, corruption, quota and service
pressure can stop the attempt or refuse foreground calls.
`repair-status` and other canonical membership readers can refuse the
staged membership. Treat their errors as an unknown status.

Require `state=committed`, the exact operation ID and generation
`GENERATION + 1`. The authority publishes one changed member identity on
the original port, with the listener, bucket map and port order intact.
The first publication can include copy and audit
counters. An exact retry can report the durable outcome without those
counters. Check `inspect-cluster` for the unchanged ordered ports and
group layout and the new generation. Verify the candidate's recorded
pin at the original port. Read known acknowledged blobs through the
authority and directly from the candidate and both survivors. Check
exact bytes, length and successful terminal status, a known range and
action results. Use [repair status](REPAIR_STATUS.md) after publication.
The normal worker verifies the new triple before retiring carried
obligations. Retain the retired volume offline and update supervision
to reopen the candidate strictly at its adopted port.

## Recover after a lost reply or process exit

Closing the `resume` connection during copying can cancel the walk and
leave copies on the candidate. A candidate failure before publication
can leave the same attempt masked and retryable. Once publication is
elected, it can complete despite a missing reply. Preserve both owner
volumes, the complete action volume and the exact attempt. Keep
`placement.v1`, `members.v1`, and the action database together. The
authority membership envelope in `members.v1` carries the in-progress
intent. Never replace it with a saved predecessor file.

If the authority exits, reap it and strictly reopen the same action
directory with the replacement-capable build. Use
`FORGE_REQUIRE_EXISTING_STORE=1` with the original `cluster` command,
authority port, ordered triples, two-ack settings, and RAM and edge
repair disabled. Clients must reconnect after an authority process restart.
[Membership and action receipt](MEMBERSHIP_RECOVERY.md#action-database-receipt)

- If still copying, strictly reopen the same candidate volume on the
  recorded port if needed and retry `resume` with the same arguments.
  The walk starts over and verifies any reusable copies.
- Strict reopen can finalize a published successor. The exact `resume`
  reports `state=committed` with the original input arguments.
- If publication was durably prepared but the predecessor still selects
  the route on reopen, recovery abandons the attempt and retains the mask.
  Follow the restore procedure if the original volume is available.
  Escalate a phase refusal, unreadable membership or unavailable original
  volume after abandonment. Preserve the files and the attempt record.

## Abort and restore the original

Abort applies before publication. If a copy command is still running,
close it and let the active operation settle before requesting abort.
Keep both volumes until the outcome is resolved.

```sh
forge-service replace-live "$ACTION_DIR" abort "$GENERATION" "$ATTEMPT" "$OWNER_PORT" "$CANDIDATE_HEX"
```

`state=abandoned` invalidates candidate publication and confirms that the
authority has closed and drained its candidate transport. The slot stays
masked at the original generation and repair obligations remain durable.
Stop and reap the candidate only after this receipt or after resolving an
uncertain outcome. The authority does not manage the owner process.
Verify the original volume and strictly reopen the original owner on
the same port with its original inventory and quota settings. Run
`restore` using the abandoned attempt's **candidate** hex value. The
authority checks the original owner pin and both survivor pins.

```sh
forge-service replace-live "$ACTION_DIR" restore "$GENERATION" "$ATTEMPT" "$OWNER_PORT" "$CANDIDATE_HEX"
```

Require `state=restored` at the original generation. Resolve a lost
restore reply by repeating the exact command after strict authority
reopen if needed. Verify acknowledged data and actions and let repair
debt drain. A committed replacement stays in effect. If the original
volume is unavailable after abandonment, leave the route masked and
preserve the survivors and both volumes. That phase requires separate
recovery.

## Linux verification targets

Run these from the candidate checkout with locked dependencies cached.
They exercise preflight, abort and recovery, and manual same-port
publication, Tree dependency verification and strict reopen on one host.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test owner_capacity replacement::
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test replace_live_abort --test replace_recovery
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test replace_live replace_live_preserves_acknowledged_cas_and_actions -- --ignored --exact
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test replace_tree nested_tree_requires_candidate_leaf_and_survives_same_port_replacement \
  -- --ignored --exact
```
