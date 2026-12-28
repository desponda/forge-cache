# Upgrade and roll back the team cache

Use this maintenance procedure on **disposable test data** in the
[installed Linux loopback team profile](TEAM_CACHE.md). Keep the original
voters, standard owner volumes, two-ACK policy and etcd/etcdctl 3.7.5.
Schedule an endpoint interruption. Stopping the pool ends the workers
and releases their shared listener. Clients must reconnect to
`grpc://127.0.0.1:19000` after it reopens.

The source entry point reopens an existing matching installation. It
refuses a different installed binary, wrapper or unit. Its `start`
command provides no in-place upgrade. The file exchange below is a
manual rehearsal on a stopped installation with an explicit rollback
gate. See the [production gates](PRODUCTION.md) for wider qualification.

## Compatibility and support

| Operation | Scope and boundary |
| --- | --- |
| Same-build worker restart | A surviving ready worker can keep accepting new connections. RPCs on an exiting worker can fail, and the pool does not replay mutations. The readiness handoff described below requires the supervisor change. |
| Stop, exchange bundle, and strictly reopen | Use a planned outage and keep the existing volumes, pins and bootstrap. Verify the exact old and new artifacts on disposable data before relying on the procedure. |
| Roll back with the original route or v1 | All four historical revisions below can read these routes. An executable rollback also requires that the older build can strictly reopen and verify the current data, including writes made by the newer build. The A/B trial exercised only the original route. |
| Roll back with v2 and turnover disabled | Only use a qualified build that understands `forge-catalog-routes-v2` and data written by the current build. Finishing a rebuild or appending a group preserves replacement history. |
| Recover after turnover activation | Keep a v3-capable build. None of the four historical revisions below reads v3. A v3-to-v3 executable rollback needs separate qualification. |
| Mixed-build worker rolling change | Experimental. The A/B trial used exact non-guest-lab ARM64 Linux artifacts and the original route. The installer provides no per-worker executable selector. Qualify v1 routes, other build pairs and the guest-lab profile separately. |
| Voter binary change, format change or snapshot restore | Separate qualification. Keep voters at 3.7.5 and other storage format options unchanged for this procedure. |

| Source revision | Reads v2 | Supervisor readiness handoff |
| --- | --- | --- |
| A `89480b5011c43abf4fe21c04271eb8fdc21cb110` | No | Earlier behavior |
| B `bb8ae6e5b50e6ee4a92b24e5128df49b4f4a7292` | Yes | Earlier behavior |
| `35c2681ace5258d334fe8e2b1f813d4f80f44655` | No | Includes the handoff fix |
| `21ffad8c47fd17d50b0c27dcab3d6deeff13ff3c` | Yes | Same supervisor implementation as `35c2681a`, with B's route codec |

The first successful CONFIG transaction from `quorum-replace` selects
a new pin before any copy worker completes. With turnover disabled,
this writes v2. With turnover enabled, replacement history stays
inside v3. A failed or timed-out command can still cross the format
boundary. A and `35c2681a` cannot decode v2 on cold startup or when a
request refreshes the route. The bootstrap is still the original file
and a successful TCP connection only shows that a listener exists.
Install compatible binaries for every serving worker and operator tool
before changing the route.

[Receipt turnover](QUORUM_TURNOVER.md#before-enabling) writes
`forge-catalog-routes-v3` at enable, even on an original placement.
Use matching compatible binaries on every role and drain all older
Forge roles and tools before enabling. The bootstrap file stays
unchanged. Cancelling a mark or finishing retirement preserves v3.

During replacement on `35c2681a`, the supervisor checks for a waiting
readiness announcement from the replacement even if its sibling has
exited. A ready replacement can keep serving on the original listener
while the newly failed slot is restarted. If neither worker establishes
readiness, or the restart budget is exhausted, the supervisor can stop.
The [Linux verification guide](VERIFICATION.md#persistent-team-service)
records the pool checks. The
`quorum_pool_keeps_replacement_when_sibling_dies_before_readiness_is_consumed`
regression failed before the fix and passed on ARM64 Linux with the fix.
The failure stopped a replacement that was already returning correct bytes
when the supervisor resumed. Neither change hands off the listener
to a new supervisor.

## Observed A/B rehearsal

The recorded run used real systemd user units on one networkless ARM64
Linux guest, three etcd 3.7.5 voters, three standard owners and router
RAM disabled. It used staged, locked musl dev binaries without debug
info. All three successful invocations retained the original bootstrap,
owner pins and voter IDs at active generation 1 and CONFIG revision 2.

- Controlled worker rolls changed the pairs A/A → B/A → B/B → A/B →
  A/A under the same A supervisor and listener inode. At each wave the
  surviving worker served a full exact read over its established connection
  while its sibling was dead. A new connection served an exact read from
  the intended replacement. The harness used signals and atomic publication
  at the executable path cached by the supervisor. The earlier two-byte
  model also showed that retargeting a symlink did not change that saved
  path.
- Owner 19101 strictly reopened the same store under B and then A. While it
  was down, three additional blobs (176,390 bytes) were acknowledged with
  three repair tickets, which drained after B rejoined. The exact bytes
  verified directly on all three pinned owners under both builds. No new
  ActionResult was acknowledged during that outage. A cold boot verified
  four ActionResults and the original 12 blobs (599,394 bytes) through
  the pool, plus all 15 seed and degraded-write blobs on every owner.
- During a scheduled A-to-B supervisor restart, the old connection closed
  and a fresh TCP connection was refused while the port was unbound. B
  recovered the same address with a new listener and new workers. With a
  client processing HTTP/2 control frames, stop-to-unbound was 0.03 s,
  unbound-to-readiness 0.17 s, and stop-to-verified-replay 1.23 s. With a
  quiescent client, those intervals were 30.04 s, 0.19 s and 31.30 s.
  These are observed marker intervals, not measurements of the exact RPC
  outage or a bound on future stops.

The first VM launch was refused before Linux booted. The successful
rehearsals used an existing kit and changed only the private test wrapper
to disable RAM. They did not run the source installer or test a complete
installed-bundle exchange. V1 append history, v2 rollback, sustained
traffic, voter upgrades, physical disk failure and power loss were outside
the A/B test. Use the following stopped procedure to qualify the actual
build pair, including its current catalog format. For a reproducible
installed comparison with a pre-upgrade restore, follow the
[standard team recovery rehearsal](TEAM_RECOVERY_REHEARSAL.md).

## Repeat with the repaired supervisor

A second ARM64 Linux rehearsal used `35c2681a` and `21ffad8c`, real
systemd units, etcd 3.7.5 and no router RAM. With the original route,
four worker swaps kept the survivor connection usable and verified
all four actions on each replacement. Three new blobs totaling 176,390
bytes were published with a missing owner. The three obligations drained
when its new binary joined. All three owners independently returned all
15 blobs after rollback and a cold boot. Restarting the entire supervisor
interrupted the client. The first verified replay finished 1.18 seconds
after requesting the stop in this run.

On a separate volume a one-byte replacement quota interrupted the first
rebuild. Version `35c2681a` refused startup before readiness at both
the rebuilding and active v2 revisions. The catalog and owner files
matched their pre-attempt observations. Version `21ffad8c` returned
the four records, completed forward recovery and reopened the pool.
These observations cover a controlled guest restart and a same-boot v2
reopen. They leave the public installer exchange, sustained traffic
and independent host loss open.

## Prepare two matching bundles

Use the same unprivileged test account that owns the installation. Set
`A` and `B` to the absolute paths of clean, pinned source checkouts. Keep
both checkouts while either installation might need its matching
`team-cache status` or `stop`. Confirm a valid current pool invocation, all
committed owners and voters healthy, `active` placement and zero repair debt.
Save the status and capacity reports, original bootstrap hash, ordered
owner ports and pins, voter identities, and a verified ledger of known
CAS and action results. Keep an independently verified, consistent recovery
backup. Budget additional space for the backup and both build artifacts.
Confirm both bundles understand the current CONFIG and stored data
before exchanging files. After turnover activation that requires v3.

With cached dependencies, build B ahead of the outage. Record the toolchain,
source revisions and SHA-256 of both binaries, the wrappers and unit files.
The example uses the native Linux target printed by the toolchain.

```bash
umask 077
STAGE=$(mktemp -d "$HOME/.local/state/forge-upgrade.XXXXXXXX")
BIN=$HOME/.local/bin
KIT=$HOME/.local/libexec/forge-team-cache
UNITS=$HOME/.config/systemd/user
ROOT=$HOME/.local/state/forge-team-cache
CONFIG=$ROOT/quorum.conf
UNIT_FILES=(forge-team-backend.target forge-team-extra.target \
            forge-team-voter@.service forge-team-owner@.service forge-team-pool.service)

NATIVE_HOST=$(cd "$B" && rustc -vV | sed -n 's/^host: //p')
(cd "$B" && cargo build --offline --locked --release --jobs 1 \
  --target "$NATIVE_HOST" --target-dir "$STAGE/build" \
  --manifest-path native/service/Cargo.toml --bin forge-service)
```

Keep a private copy of the **installed** A files, rather than relying on
another A build to reproduce them. Verify that the wrapper and the unit
files match A's checkout. Stage the B files together in a separate
directory. Each bundle contains the Forge executable, the kit wrapper and
the five files in `UNIT_FILES`. The checkout's `team-cache` entry point
stays in its own checkout. Keep the installed etcd and etcdctl unchanged.

```bash
(
  set -eu
  mkdir -m 700 "$STAGE/A" "$STAGE/B"
  cmp -- "$A/deploy/team/forge-team-cache" "$KIT"
  install -m 0755 "$BIN/forge-service" "$KIT" "$STAGE/A"
  install -m 0755 "$STAGE/build/$NATIVE_HOST/release/forge-service" \
    "$B/deploy/team/forge-team-cache" "$STAGE/B"
  for unit in "${UNIT_FILES[@]}"; do
    cmp -- "$A/deploy/team/$unit" "$UNITS/$unit"
    install -m 0644 "$UNITS/$unit" "$STAGE/A/$unit"
    install -m 0644 "$B/deploy/team/$unit" "$STAGE/B/$unit"
  done
  sha256sum -- "$CONFIG" > "$STAGE/quorum.sha256"
  cd "$STAGE"
  sha256sum -- A/* B/* > bundle.sha256
)
```

Stop on any failed command or missing bundle file. Each bundle must
contain exactly the executable, wrapper and five units before the outage.

## Stop and install B

1. Quiesce client writes and resolve every ambiguous mutation using
   verified CAS readback or the current action result. Freeze any append,
   replacement and other catalog mutation during the maintenance window.
2. Run `"$A/team-cache" stop` and require a confirmed clean stop. It checks
   the pool, voters and owner units, including the extra triple. Inspect
   the unit journals if it fails, and leave the installation unchanged
   pending diagnosis. An inactive backend target alone is insufficient. Verify
   that port 19000 is unbound. Keep the user manager and account stable.
3. Verify the saved checksums before installing. Exchange only the seven
   bundle files, preserving their fixed paths and modes. Confirm the current
   contents still match the saved A bundle. The example
   below publishes each regular file with a same-directory rename.
   Exclude concurrent starts, logins that start services, and reboots
   during the exchange.
   Keep all roles stopped if the exchange fails partway. Finish one
   verified bundle or restore the old one before starting any unit.

```bash
publish_team_file() {
  local mode=$1 source=$2 destination=$3 temporary
  [[ -f $source && ! -L $source && -f $destination && ! -L $destination &&
     -O $destination && $(stat -c %h -- "$destination") == 1 ]] || return 1
  temporary=$(mktemp "${destination}.upgrade.XXXXXXXX") || return 1
  if install -m "$mode" "$source" "$temporary" &&
    cmp -- "$source" "$temporary" &&
    mv -fT -- "$temporary" "$destination"; then
    return 0
  fi
  rm -f -- "$temporary"
  return 1
}

check_team_bundle() {
  local bundle=$1 unit
  cmp -- "$bundle/forge-service" "$BIN/forge-service" &&
    cmp -- "$bundle/forge-team-cache" "$KIT" || return 1
  for unit in "${UNIT_FILES[@]}"; do
    cmp -- "$bundle/$unit" "$UNITS/$unit" || return 1
  done
}

install_team_bundle() {
  local bundle=$1 unit
  (cd "$STAGE" && sha256sum -c bundle.sha256) || return 1
  sha256sum -c "$STAGE/quorum.sha256" || return 1
  publish_team_file 0755 "$bundle/forge-service" "$BIN/forge-service" || return 1
  publish_team_file 0755 "$bundle/forge-team-cache" "$KIT" || return 1
  for unit in "${UNIT_FILES[@]}"; do
    publish_team_file 0644 "$bundle/$unit" "$UNITS/$unit" || return 1
  done
  check_team_bundle "$bundle"
}

check_team_bundle "$STAGE/A" && install_team_bundle "$STAGE/B"
```

4. Run `systemd-analyze --user verify "$UNITS/forge-team-backend.target" "$UNITS/forge-team-pool.service"`
   and then `systemctl --user daemon-reload`. Start
   `forge-team-backend.target` and, if its triple is committed,
   `forge-team-extra.target`. Require the original voter identities and
   all committed owners to reopen, with their existing pins and ports.
   Use `"$KIT" "$ROOT" "$BIN" check` to compare the placement, repair count
   and owner samples to the preflight. Start `forge-team-pool.service`
   after the backend checks pass. This uses the installed strict-open
   units. Keep `quorum.conf`, the enablement links and the volumes in place.
   If the backend checks fail or time out, leave the pool stopped. Confirm
   current unit invocations after correcting readiness or identity errors.
5. Run `"$B/team-cache" status` after the pool reports readiness in its
   current invocation. Verify the bootstrap checksum again, the same
   generation and pins, and exact acknowledged CAS and action results
   through fresh client connections at port 19000. Use direct pinned
   owner readback for replica contents. For the single-triple test use the
   matching [quorum probe](../native/service/examples/quorum-probe/README.md)
   with the recorded fixture IDs. Run a small, disjoint test write
   and verify it from a new connection. Record the outage window and any
   failed RPCs. Keep this qualification separate from growth or owner
   replacement.

## Decide whether rollback is safe

Before stopping the installed build for rollback, read authoritative
`quorum-status` and `quorum-capacity` using that build with
`FORGE_MIRROR_ACKS=2`. Require matching generation and CONFIG revision,
active placement, expected pins, zero repair debt and an accounted-for
ledger. A positive `receipt_serial` in status means v3, including when
`marked_receipts` is empty. Stop this rollback procedure on v3 and
keep the compatible bundle and current state. A failed or timed-out
enable may already have crossed that boundary. A pre-turnover cut
requires the separate [whole-team restore procedure](TEAM_RESTORE.md)
and its own acknowledgement ledger.

For a return to A or `35c2681a`, require `replacement_history.used` to
be `"0"` in the current build's capacity JSON. Confirm the target
executable supports every format it will encounter. Without a valid
observation, retain the compatible build and recover the original
metadata majority before choosing the executable. Follow
[lost-volume recovery](QUORUM_REPLACE.md) for an interrupted rebuild.

When A is eligible, quiesce and resolve writes, run `"$B/team-cache" stop`,
and repeat the stopped exchange using
`check_team_bundle "$STAGE/B" && install_team_bundle "$STAGE/A"`.
Reload and start the same backend and pool units, then check
`"$A/team-cache" status`. Verify both the original ledger and the records
acknowledged by B on the current volumes. Treat a strict-open refusal,
unexpected epoch or changed pin as a failed rollback. Preserve the state
for diagnosis. The binary exchange leaves every catalog and owner volume
in place. Snapshot restore would be a different recovery operation with a
separate acknowledgement ledger.

## Upgrade only the installed team helper

Use this shorter exchange when the running Forge binary already supports
`FORGE_REUSE_GAPS=1` and the five installed unit files match the new
checkout byte for byte. Keep owner markers absent during the exchange.
Set `A` to the checkout matching the installed helper and `B` to the
checkout containing the new helper. Use the `BIN`, `KIT`, `ROOT`,
`UNITS`, `STAGE` and `UNIT_FILES` assignments above, stopping before
`NATIVE_HOST`, and define `publish_team_file` as shown above.
If the Forge binary or units also need upgrading, use the full stopped
bundle exchange and its compatibility checks.

The new checkout's `team-cache start` refuses source drift before it can
install the helper. Quiesce clients, confirm active placement and zero
repair debt, then stop with `"$A/team-cache" stop`. Require a clean stop
of every role and an unbound port 19000. Exclude concurrent starts while
publishing the helper.

```bash
(
  set -eu
  cmp -- "$A/deploy/team/forge-team-cache" "$KIT"
  for unit in "${UNIT_FILES[@]}"; do
    cmp -- "$B/deploy/team/$unit" "$UNITS/$unit"
  done
  install -m 0755 -- "$KIT" "$STAGE/helper.original"
  sha256sum -- "$STAGE/helper.original" "$B/deploy/team/forge-team-cache" > "$STAGE/helpers.sha256"
  sha256sum -c -- "$STAGE/helpers.sha256"
  publish_team_file 0755 "$B/deploy/team/forge-team-cache" "$KIT"
  cmp -- "$B/deploy/team/forge-team-cache" "$KIT"
)
```

Use a fresh private `STAGE` for this exchange. After a successful
publication, start the existing backend target and any committed extra
target, run `"$KIT" "$ROOT" "$BIN" check`, then start the pool as in
step 4 above. No unit reload is needed for this helper exchange. Use
`"$B/team-cache" status` and verify the original pins, repair count and
known content. If rolling back the helper, disable any owner markers
using the [per-owner procedure](TEAM_CACHE.md#enable-gap-reuse-on-one-stopped-owner). Then stop with the currently matching
checkout, check `helpers.sha256`, publish `"$STAGE/helper.original"` with
mode `0755` using `publish_team_file`, and restart and check with the
original checkout. Keep the same service binary and original state.
