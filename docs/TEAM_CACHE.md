# Run a Kiln team cache on one Linux host

<a name="run-the-forge-team-cache-on-one-linux-host"></a>

Bazel uses one address, `grpc://127.0.0.1:19000`. If a router worker
restarts, clients can reconnect to the other worker at that address.
Three storage owners hold the first group of file copies. Three etcd
voters maintain the shared catalog of build results and file locations.
[See what keeps working during a restart](CHOOSE_A_CACHE.md#do-i-need-etcd).

Use this kit on a trusted, isolated Linux host. Every port,
including etcd client and peer ports, binds to IPv4 loopback. Processes
with access to that loopback interface can use the services. Run the
client workspace on the same host and network namespace.

Use an unprivileged Linux account with systemd user services, Rust 1.89 or
newer, a native C compiler and archiver, Bash 4.4 or later, GNU coreutils,
util-linux `flock` and iproute2 `ss` for fresh provisioning. Supply trusted
executable etcd and etcdctl **3.7.5** in `~/.local/bin`. Keep the current
user's journal available for the pool and owner readiness checks. The kit
uses the [two-copy write policy](QUORUM.md#enroll-a-two-copy-catalog)
with one initial owner triple, one optional append, standard 16 MiB
objects and a 3 MiB batch limit by default. The optional
[installed large profile](#install-the-large-profile) begins with three
dedicated large owners on the same ports.

## Start from source

For a standard team, use a persistent filesystem and check the
[space and memory budget](#budget-and-qualify) first. For files over 16 MiB,
use the [large profile](#install-the-large-profile). From the checkout:

```sh
./team-cache start
```

The command checks the local prerequisites, builds the locked native
service, and installs matching files in `~/.local/bin`, `~/.local/libexec`
and `~/.config/systemd/user`. It refuses mismatched files, overridden
units and occupied initial ports. Cargo can fetch its locked dependencies.
Use `CARGO_NET_OFFLINE=true ./team-cache start` with the locked sources
and Rust toolchain already cached. An absolute `CARGO_TARGET_DIR` lets
each start reuse the same native release artifacts. Keep that directory,
checkout and build settings fixed across a strict restart. The installer
compares the built binary and kit with the installed files before opening
preserved state. Progress goes to stderr.

On first use, the kit prepares owner identities, bootstraps three voters,
starts the backend, enrolls the original pins and starts the pool. The
start command prints only `grpc://127.0.0.1:19000` to stdout after the pool
and catalog checks pass. Subsequent starts reuse the matching files and
strictly reopen the preserved volumes. Keep the
`~/.local/state/forge-team-cache` directory and its `quorum.conf` intact.
A changed source build or modified unit needs separate operator review.

```sh
./team-cache status
./team-cache summary
journalctl --user -u forge-team-pool.service -n 30
./team-cache stop
```

`summary` prints a [capacity report](QUORUM_CAPACITY.md#read-the-summary)
with the active route, repair count, replacement slots and per-owner
limits. Check the exit status. A complete report can show a full store.
An incomplete report can still show the observations that succeeded.
The wrapper also checks the pool invocation.

`status` probes the catalog, owner health and capacity. It requires the
same active pool invocation and its startup readiness record before and
after those probes. It still shows backend diagnostics if the pool exits.
A missing journal record can cause a failed check. This check cannot
guarantee that the next client request will succeed.
`stop` requests a coordinated stop and waits for the pool, voters and all
owner units, including any expanded triple, to become inactive. It returns
an error for failed units or if it cannot confirm clean shutdown within its
deadline. Review the named unit journals on error before touching any
volumes. The command keeps the data. Startup
at login follows the existing user manager policy. The command leaves
unit enablement and linger settings alone.

For the explicit operator commands later in this guide, define this
function in the Bash shell where you will run them:

```bash
team_cache() {
  "$HOME/.local/libexec/forge-team-cache" \
    "$HOME/.local/state/forge-team-cache" "$HOME/.local/bin" "$@"
}
```

If bootstrap or enrollment fails, preserve the original state root and
inspect the unit journals. Once the kit or pool unit has been installed,
a start with a missing state root refuses provisioning. This also covers
an interrupted first install after publication. Preserve the installed
files and diagnose or restore the original state before starting again.
After a failed or interrupted fresh start, the
entry point stops and checks the units it requested. It reports cleanup
failures separately from the startup error. The entry point refuses a root
with a missing bootstrap marker or catalog file. For a completed bootstrap with no
`quorum.conf`, verify the original voter and owner units, ports and
volumes before attempting the explicit `team_cache enroll` operation.
An ambiguous enrollment or incomplete catalog file calls for diagnosis
using the [quorum recovery contract](QUORUM.md#start-a-disposable-cluster).
Wait for the current unit start when consulting readiness logs.

| Role | Ports | Persistent directories |
| --- | --- | --- |
| etcd clients | 2379, 2381, 2383 | `voter-1`, `voter-2`, `voter-3` |
| etcd peers | 2380, 2382, 2384 | Same voter directories |
| CAS owners | 19101, 19102, 19103 | `owner-1`, `owner-2`, `owner-3` |
| Client endpoint | 19000 | Workers share the pinned `quorum.conf` |

`check` runs `quorum-status`, `quorum-health` and `quorum-capacity`
with the enrolled two-ack policy. For fresh enrollment, require
generation 1, active state, the expected ports, usable capacity samples
and zero repair tickets. After a successful status probe the kit keeps
both health and capacity reports, including partial reports from a
degraded cluster. Those probes can fail while a majority and two pinned
owners still serve some requests. Compare quota headroom and filesystem
space separately. An unavailable owner has unknown capacity.

The pool readiness line `127.0.0.1:19000` is emitted after both workers
are ready. View it for the current start with
`journalctl --user -u forge-team-pool.service -n 30`. Confirm the
application path with a real workspace. The `check` commands probe
metadata and owners directly. They do not send a request through the pool.

## Require an installed data mount

This single-host kit places all voters and owners under one state root.
Use a **persistent** data volume here. Removing that volume would also
remove the metadata needed to rebuild. For a replaceable payload disk,
use independently hosted voters and owners as described in the
[volume qualification plan](decisions/0030-replaceable-data-volumes.md).
The kit does not support a separate ephemeral owner mount. For separately
managed owners, see the [ephemeral owner-storage guide](EPHEMERAL_STORAGE.md).
The mount check below guards the kit's state directory. It cannot protect
an entire cache from losing the machine.

For a new standard or large installation on a dedicated volume, mount the
intended writable filesystem at the canonical `$HOME/.local/state` before
the first start. Keep `$HOME/.local/bin` outside that filesystem. This
option applies to all owner and voter slots, including an extra triple.
It requires a separate filesystem from the mount's parent and no nested
mounts within the data volume. The interlock uses util-linux `findmnt`
and Linux procfs. Validate the actual backing volume with the
[volume recovery procedure](VOLUME_RECOVERY.md) before recording it.

The operator records one identity in two private files. With the
prerequisite tools already staged in `$HOME/.local/bin`, run from Bash
after verifying the mount. Use the same existing files on restart.

```sh
state="$HOME/.local/state"
bin="$HOME/.local/bin"
findmnt --mountpoint "$state" --submounts -o TARGET,SOURCE,FSTYPE,OPTIONS
# Confirm the intended separate volume is mounted directly here and writable.
test ! -e "$state/forge-team-cache" && test ! -L "$state/forge-team-cache" || exit 1
id=$(cat /proc/sys/kernel/random/uuid) || exit 1
(
  umask 077
  set -o noclobber
  printf '%s\n' "$id" >"$bin/.forge-team-data-volume" &&
    sync -f "$bin" &&
    printf '%s\n' "$id" >"$state/.forge-team-data-volume" &&
    sync -f "$state"
) || exit 1
deploy/team/forge-team-cache "$state/forge-team-cache" "$bin" volume-check || exit 1
```

The first file is the persistent opt-in. Writing it first makes an
interrupted setup refuse startup until the matching volume marker is
present. Preserve either existing marker and investigate an interrupted
setup instead of generating a new identity. The installer and service
roles never create these files or format a device.

The source installer checks the mount before building and again before
publishing the kit or starting units. Either marker triggers that check,
so an interrupted setup with only one marker refuses startup. If store
provisioning was interrupted, restore the enrolled mount and follow the
[bootstrap and enrollment instructions](#start-from-source).
Each direct kit role start also requires an exact writable mount and the
matching volume marker. Owner and voter paths use the pinned mount
descriptor, and strict reopen still requires their existing files. The
catalog continues to enforce the original owner and voter identities.
Both `./team-cache status` and `./team-cache summary` refuse observations
when the enrolled mount cannot be verified. The refusal names the
expected path and prints a read-only mount inspection command and a
`volume-check` command to use after restoring the original volume.
Use `./team-cache stop` during a marker failure. The [guarded standard owner
replacement](QUORUM_REPLACE.md#provision-and-start-the-new-owner) can
prepare a fresh slot on the intact enrolled filesystem. For a large team,
follow [installed large owner replacement](#replace-a-lost-installed-large-owner).
Keep both markers outside the copied state tree in your recovery records.
A missing volume, foreign volume marker or lost store is a refusal.
Stop the team before planned unmounts or storage changes. Reattach the
original volume before retrying. A byte-for-byte clone can retain these
identities, so keep any clone fenced from the original team.

### Check an installed owner before reopen

The no-slot `volume-check` above remains a mount and marker check for first
installation. It can succeed before the state root or owner stores exist.
Both forms require the enrolled mount interlock and matching markers. The
helper does not create them.
After restoring an enrolled volume, use the optional owner slot to check
one installed owner before reopening the team. Run the whole procedure
from the checkout that matches the installed helper, and use that
installation's state and kit paths. The installed version must support
`volume-check SLOT`. If it lacks the slot form, stop this preflight.
Use the matching checkout for team stop and strict reopen under your
existing recovery procedure. Before retrying this recipe, qualify and
install a bundle that supports the slot form and use its matching checkout.
The [upgrade rehearsal](TEAM_UPGRADE.md) covers standard owners on
disposable test data. Production, large-owner and restored installations
require separate upgrade qualification.

Stop the team first and confirm the mount is the intended writable filesystem.

```sh
state="$HOME/.local/state"
root="$state/forge-team-cache"
bin="$HOME/.local/bin"
kit="$HOME/.local/libexec/forge-team-cache"
slot=2

./team-cache stop &&
  findmnt --mountpoint "$state" --submounts -o TARGET,SOURCE,FSTYPE,OPTIONS &&
  "$kit" "$root" "$bin" volume-check "$slot"
```

If the stop or mount inspection fails, resolve that failure before
checking any owner. Use a slot from 1 through 6 and repeat for each owner
you need to preflight.
The check requires the installed state and bootstrap marker. It verifies
the selected owner's local directory and profile-specific index and payload
files, the installed profile markers, readability, and the catalog file's
size and profile header. For slots 4 through 6 it also requires the
completed extra-triple marker.

This is a local layout check, not a store audit or a live catalog check. It
does not verify an owner's pinned identity, the full `quorum.conf` checksum,
payload contents, or active placement. A successful check is not proof that
the owner can reopen. Reopen through the installed strict roles, then check
the team and known bytes before resuming clients.

```sh
./team-cache start && ./team-cache status
```

Use the [workspace hit check](#attach-and-verify-a-workspace) to confirm a
known result and its materialized bytes through the client endpoint.

The installed kit still keeps voters and owners under the same state root.
Use persistent storage for that root. A separate replaceable owner disk
needs independently managed owners and stable voter directories outside
the owner disks. The slot check does not configure or qualify that layout.
See [replaceable owner storage](EPHEMERAL_STORAGE.md) for its recovery
limits.

## Install the large profile

Use a fresh installation on a trusted Linux host with the prerequisites
above. This installs a large shared catalog. The foreground
[local large cache](FIRST_BUILD.md#cache-a-project-with-large-file-outputs)
uses its own local authority and a separate command. The installer uses
the canonical login home, the same user-unit
names and the same state root as the standard kit. The two profiles cannot
share those paths. Keep any existing installation intact. The owner and
router filesystems must support anonymous `O_TMPFILE` scratch and read-only
reopen through `/proc/self/fd`. Use a kernel and filesystem that support
the pool's no-symlink scratch directory checks.

From the checkout, with the locked Cargo dependencies cached:

```sh
FORGE_TEAM_PROFILE=large CARGO_NET_OFFLINE=true ./team-cache start
./team-cache status
./team-cache summary
```

Expect `grpc://127.0.0.1:19000` after both pool workers report ready. In
status require generation 1, three healthy pinned owners on
19101–19103, two acknowledgements and zero repairs before the first build.
Use the [first-build check](FIRST_BUILD.md#verify-an-installed-large-team-cache)
to confirm that a workspace can fetch the exact output through the pool.

`FORGE_TEAM_PROFILE` selects provisioning on the first start. After that,
`bootstrap.complete` records `forge-team-cache-large-v1`. The installer
prepares `payload.v1.seg` and `index.large.v1.redb` in each owner directory
and starts each owner in strict mode. The pool uses the dedicated
`router-scratch/worker-0` and `router-scratch/worker-1` directories under
the state root. Each is private and reserved for that worker slot. Keep
the whole root on its original mount. Retain empty scratch directories
and their layout across restarts. The Rust pool checks slot identity
and exclusive lease ownership while its supervisor is running.

For a full restart, quiesce client writes and require a clean stop:

```sh
./team-cache stop &&
  CARGO_NET_OFFLINE=true ./team-cache start &&
  ./team-cache status
```

The restart reads the saved profile and reuses the original voters,
bootstrap and owner files without enrollment. A conflicting profile,
missing large owner file or missing or linked scratch directory is cause
to stop and inspect the original state. Use the same binaries and unit
files. The large marker records the provisioned profile before enrollment.
Keep standard data in its original installation. A fresh installation
requires an absent state directory.

The installed large pool leaves frontend payload RAM caching unset.
Budget up to 256 MiB of scratch per router worker and per owner, for
1,280 MiB with three owners or 2,048 MiB with six.
These caps are file reservations. Leave separate space for the owner
quotas, indexes, voter WAL and snapshots, and filesystem headroom.
The standard unit definitions also supply the memory and task ceilings
for this profile. In the large catalog, ByteStream files are capped at
128 MiB, batches at 3 MiB aggregate, and an action at 192 MiB of
distinct dependency payloads. The catalog permits 65,536 CAS receipts,
16,384 actions, 64 MiB of encoded action data and 4,096 repair tickets.
Two durable owner commits plus a repair ticket can acknowledge a CAS
write during a single owner outage. Action publication requires three
verified dependency copies.

Use the [large append procedure](#append-a-large-owner-triple) with
append-capable binaries. Large installations have no supported
`team-copy` backup or restore workflow, and gap reuse is unavailable.
Use strict reopen when the original disk returns. Preserve and diagnose
any incomplete root after a cancelled bootstrap before retrying. For
separately managed routers, see the [direct large quorum setup](LARGE_TEAM.md).
Both profiles remain subject to the [production gates](PRODUCTION.md#evidence-required-before-release).

For an isolated acceptance run, use a separate disposable unprivileged
Linux account with a working user manager, matching offline Cargo
inputs, trusted Bazel 7.6.1 and the matching `quorum-audit` example.
Run the [installed large acceptance drills](VERIFICATION.md#installed-large-team)
to check strict reopen, repair, replacement and live append with real builds. Each
run provisions a fresh installation and keeps its evidence and stores.

## Attach and verify a workspace

Follow the [team acceptance rehearsal](TEAM_ACCEPTANCE.md) for verified Bazel
hits, an owner outage, repair, a six-owner append and strict restart.

Choose a local Bazel target that produces regular file outputs. Run
the same target from two fresh output bases to distinguish a remote
hit from a locally reused result.

```sh
target=//path/to:target  # replace with a target in the current workspace
bases=$(mktemp -d)
bazel --output_base="$bases/first" build "$target" \
  --remote_cache=grpc://127.0.0.1:19000 --remote_upload_local_results=true
bazel --output_base="$bases/second" build "$target" \
  --remote_cache=grpc://127.0.0.1:19000 --remote_accept_cached=true \
  --remote_upload_local_results=false --remote_download_outputs=all
```

Check for a remote cache hit for the chosen action and compare the
resulting output bytes. Builds with local fallback may still succeed
during a cache outage. Save the hit counts and diagnostics. Keep the
`--remote_cache` flag in a workspace-specific Bazel configuration once
the check passes. This kit keeps directory-action publication disabled.

## Add three owners without stopping the pool

Use this procedure with the standard profile. For dedicated large
owners, follow [the large append procedure](#append-a-large-owner-triple).

This kit permits one explicit append. The new members use
`owner-4` through `owner-6` on ports **19104–19106**. The existing
client endpoint, three voters, original owner ports and `quorum.conf`
stay in place. Confirm capacity for the additional stores, their
processes and stranded copies before provisioning.

1. With the original pool and owners running, run `team_cache check`.
   Require active generation 1, the original triple, healthy pins and
   zero repair debt. Resolve existing repairs before preparing.
2. Run the following commands from the same operator shell. Verify the
   three added owner units print their expected listener addresses for
   the current start. This step enables the extra target for subsequent
   backend starts. The default backend target on an unexpanded kit has
   no dependency on the extra target.

   ```sh
   team_cache prepare-extra
   systemctl --user enable --now forge-team-extra.target
   ```

   Provisioning claims the extra triple once before writing any store.
   The added units require a completed provision and use strict reopen.
   If provisioning is interrupted, leave the pool serving the original
   group and preserve the extra claim and partial stores for diagnosis.
   Do not start or prepare an incomplete triple.
3. Run the exact prepare, observe its revision, and then run one
   grow worker. Use a clean environment for catalog commands.

   ```sh
   team_quorum() {
     local verb=$1
     shift
     env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
       "$HOME/.local/bin/forge-service" "$verb" \
       "$HOME/.local/state/forge-team-cache/quorum.conf" "$@"
   }
   team_quorum quorum-prepare 1 1 19104,19105,19106
   team_quorum quorum-status
   # Continue after confirming generation 1, copying, weight 1 and the exact destination.
   team_quorum quorum-grow 1 1 19104,19105,19106
   team_quorum quorum-status
   team_cache check
   ```

   Kiln pins all six owners and checks for zero debt atomically at
   prepare. Writes can be refused during the transition because the
   enrolled two-ack policy requires all copies during a prepared
   append. The listener and workers stay up. Keep ordinary builds
   running if appropriate and retain any retries or failures in the
   workload evidence.
4. Require active generation 2, both ordered triples, no prepared
   destination and six healthy pinned owners. Verify exact outputs
   from a known pre-append target and a fresh build through port 19000.
   Use the [direct copy audit](QUORUM_GROWTH.md#prepare-and-grow) if
   validating physical replica placement. After a later planned
   restart, keep the extra target enabled and reopen all committed
   volumes using the original bootstrap file. Repeat status, health
   and application checks.

If prepare or grow is interrupted or a response is lost, read
`quorum-status` before taking further action. If generation 2 is
active, audit the successor. For the exact pending destination, follow
the [quorum recovery procedure](QUORUM_GROWTH.md#recover-an-interrupted-append)
to retry, take over after the old worker has stopped, or abort using
the current revision. If the predecessor remains active after an abort,
restore all required pins and drain any new debt before choosing a
fresh prepare. Keep both triples. A retry can reverify copies from
an interrupted attempt. Never re-enroll the catalog or initialize a
missing committed owner.

After growth, [reclaim historical copies](QUORUM_RECLAIM.md) on one
original owner at a time. Keep the current owners available. Check the
manifest count and the physical segment length separately. A shared
chunk can stay live after a historical manifest is gone.

## Append a large owner triple

Install matching append-capable binaries before beginning this
procedure. Keep the pool running throughout the append. The kit manages
one extra triple, on ports 19104–19106. Before provisioning,
confirm the original group is healthy, the catalog is active at generation
1 with zero repair tickets, and the mount has room for three more owner
stores and their scratch. The catalog's receipt and action limits stay fixed.
Run one placement operation at a time.

```sh
team_cache prepare-extra &&
  systemctl --user enable --now forge-team-extra.target
```

`prepare-extra` reads the pinned voter catalog before creating a claim.
It requires the original active two-ack triple with no pending destination.
The three extra ports must be free and their units should still be stopped.
Enabling the extra target starts the prepared stores in strict mode.

Save the three ordered `slot=… port=… pin=…` lines from provisioning.
Before growing, confirm current unit readiness and compare the large
Capabilities pins on all three ports with that receipt. A completed
large provision uses the `forge-team-cache-large-extra-v1` marker.
Keep the extra target enabled for restart after activation. On a cold
large start, the installer waits for the current readiness records of
the original three owners and any enabled extra triple. They share a
30-second deadline. A missing record stops the launcher before it starts
the pool. Inspect the named unit and the pinned volume, correct the cause
and rerun the launcher. A running pool continues to handle owner outages.

If provisioning is interrupted, inspect the original root and use
`quorum-status` with the original CONFIG and `FORGE_MIRROR_ACKS=2` to
establish the catalog state. Retry `prepare-extra` only after a preflight
refusal with no claim, completion marker or destination stores, and an
unchanged active original placement. Preserve any existing claim and
files. An incomplete provision has no automatic resume. Leave its units
stopped. If the catalog has already prepared or activated the extra
ports, recover their original pinned volumes even when the paths are
missing. If the completion marker survived but the receipt was lost,
establish the original pins independently before submitting `quorum-grow`.

With the original bootstrap and a new private canonical scratch directory
separate from the pool, owner and voter paths, run the catalog operation.
Budget one additional 128 MiB coordinator scratch file. Start here only
after verifying all six pinned endpoints.

```sh
CONFIG="$HOME/.local/state/forge-team-cache/quorum.conf"
SERVICE="$HOME/.local/bin/forge-service"
# Set GROW_SPOOL to the absolute path of a dedicated empty directory.
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_CLUSTER_SPOOL_DIR="${GROW_SPOOL:?set GROW_SPOOL}" \
  "$SERVICE" quorum-grow "$CONFIG" 1 1 19104,19105,19106
team_cache check
```

Require active generation 2 with six ordered pins, the same client endpoint,
zero repairs and no destination. Verify moved bytes at the assigned owners
and a real routed hit. Then check the same result after a deliberate
`./team-cache stop` and matching `./team-cache start`. Keep all three added
volumes, their enablement, and the bootstrap. If enablement was removed
after activation, restore it with `systemctl --user enable --now
forge-team-extra.target` before retrying startup.

If the grow command fails, inspect status before taking another action.
Stop and reap the prior worker before inspecting a pending attempt.
With a matching prepare and a null worker revision, repeat the original
`quorum-grow`. With a recorded worker revision, use it and the original
coordinator scratch setting for `quorum-resume`. An abort uses the exact
prepared CONFIG revision.
Only disable or stop the extra target after confirming the original route
is active with no pending destination. Preserve copied data in either case.
Follow the [large quorum growth recovery controls](QUORUM_GROWTH.md#destination-loss-and-rollback).

## Enable gap reuse on one stopped owner

Use this procedure with the standard profile.

On an installation of this checkout, enable [interior gap reuse](QUORUM_RECLAIM.md#use-interior-space)
per installed CAS owner. The marker is absent by default. The helper
checks `owner-N.reuse-gaps` directly under `ROOT` for the selected owner
unit, where `N` is 1 through 6 for an enrolled slot. The file must be
owned by the service account, regular, single-link, mode `0600`, and
contain exactly `forge-team-reuse-gaps-v1` followed by one newline.
An invalid marker, including a dangling symlink, refuses that owner's
start. The helper starts the selected owner with `FORGE_REUSE_GAPS=1`
and the existing limits. Other slots, voters and the pool keep their
usual environment.

The service strictly reopens the original pinned standard owner and
audits ownership before binding the listener. It requires a clean
segment with no unpublished tail, local actions or local placement
receipt. The owner serves CAS and refuses direct action publication.
The team quorum router still owns ActionCache metadata. Append remains
the first choice when the upload fits. Gap reuse is bounded and needs
an eligible span. Enabling it leaves the configured limits in place.

Confirm all committed members are healthy, placement
is active and pending repairs are zero. Exclude concurrent operator
starts, reboots and topology changes. Set `N` to the selected enrolled
slot and `ROOT` to `$HOME/.local/state/forge-team-cache`. Stop only its unit and check `ss` reports no
listener on its port. The example requires a clean stop before creating
the marker.

```bash
(
  set -eu
  [[ ${N-} == [1-6] ]]
  unit=forge-team-owner@$N.service
  port=$((19100 + N))
  marker=$ROOT/owner-$N.reuse-gaps
  timeout --kill-after=2s 40s systemctl --user stop "$unit"
  state=$(systemctl --user show "$unit" --property=ActiveState,MainPID,ControlPID,Result --all)
  grep -qx 'ActiveState=inactive' <<< "$state"
  grep -qx 'MainPID=0' <<< "$state"
  grep -qx 'ControlPID=0' <<< "$state"
  grep -qx 'Result=success' <<< "$state"
  listeners=$(ss -H -ltn "sport = :$port")
  [[ -z $listeners && ! -e $marker && ! -L $marker ]]
  umask 077
  temp=$(mktemp "$ROOT/.owner-$N.reuse-gaps.XXXXXXXX")
  trap 'rm -f -- "$temp"' EXIT
  printf '%s\n' forge-team-reuse-gaps-v1 > "$temp"
  chmod 0600 -- "$temp"
  mv -nT -- "$temp" "$marker"
  [[ ! -e $temp ]]
  [[ -f $marker && ! -L $marker && -O $marker && $(stat -c '%a:%h' -- "$marker") == 600:1 ]]
  printf '%s\n' forge-team-reuse-gaps-v1 | cmp -s -- "$marker" -
  systemctl --user start "$unit"
)
```

Check the current owner invocation's readiness at `127.0.0.1:PORT` in
its journal. Run the matching checkout's `team-cache status` and require
the original pin for the selected port, unchanged placement and drained
repair debt. A write while this member was offline may have queued work. Directly read back known CAS bytes from that owner and
verify known ActionResults through the pool before working on another owner.

To restore the default admission behavior, repeat the stop and listener
checks for the same owner. Move only its marker into a private archive
outside the recognized path, then start the same unit and repeat the
readiness and content checks. This changes future admissions while
preserving the data and chunk placements already committed. If startup
refuses an invalid marker or the store audit fails, preserve the volume.
Diagnose the journal with the owner stopped. Correct or archive the
marker, then use `systemctl --user reset-failed "forge-team-owner@$N.service"` if the restart
limit was reached. Treat any audit error as unresolved until the original
store is verified.

## Plan maintenance

For a planned service change, follow the [upgrade and rollback guide](TEAM_UPGRADE.md).
Check which placement formats the previous build can open before you
replace a member. For a standard installation, [capture and verify a
stopped copy](TEAM_RESTORE.md). Restore to a fresh directory and
validate the original pins, pending repairs and a known build before
resuming traffic. A restore discards acknowledgements newer than the cut.

## Restart and recover

Use `systemctl --user restart forge-team-owner@2.service` or
`forge-team-voter@2.service` for a single role. Keep the store and port
together. Check status, debt and exact readback of known artifacts
after rejoin. Use `./team-cache stop` for a coordinated stop including the
pool. Wait for a successful exit before volume work. The backend target can
be inactive while individual roles are still deactivating. The pool has 40 seconds to
stop and reap its two workers before systemd can force-kill the unit.
Each owner has 35 seconds to stop, allowing its 30-second gRPC drain.
Restarting the whole pool
unit closes its listener until the new pool binds. Within one running
pool, the other worker keeps the inherited socket when its sibling
restarts. A connection on the exiting worker can still break.
Clients must reconnect. For an ambiguous mutation, check routed CAS
visibility and bytes or read the current authoritative action before
deciding whether to retry. The pool does not replay mutations.

On a full cold start, let the original voters form a majority and the
original owners reopen. Startup refusals can consume the systemd
restart budget. After correcting the volume, executable or port issue,
use `systemctl --user reset-failed UNIT` then start that unit again.
Lost quorum can block reads of published data as well as writes.
One owner outage can allow new writes with two durable replies plus a
quorum repair ticket. A second loss, invalid pin, full store or
exhausted repair ledger can refuse writes. Preserve the original
state after a refusal. See [quorum repair and limits](QUORUM.md#publication-and-limits).

For a permanently lost standard owner volume, use the [team replacement procedure](QUORUM_REPLACE.md)
only after checking both surviving members, the current generation,
the lost pin and the remaining replacement slots. Keep the original
bootstrap and voters. A newly installed owner at the same port needs a
new identity. Selecting it changes the catalog format and requires
compatible binaries for every route reader going forward.

### Replace a lost installed large owner

Use this procedure for one permanently lost owner store on an otherwise
intact, enrolled single-host large team. If the original large payload and
index are intact, use the [strict same-store restart](#restart-and-recover)
with the original pin. Loss of the entire installed data volume also loses
the voters and cannot be repaired by this procedure. For replaceable payload
disks, provision owners separately from persistent voters and qualify that
failure model on the intended hardware.
[Volume qualification plan](decisions/0030-replaceable-data-volumes.md)

**Check the surviving team.** Keep the original bootstrap, both volume
markers, and the `bootstrap.complete` large profile marker. Use matching
installed binaries and wrapper with large replacement support. Upgrade all
route readers before selection. The first replacement writes a
`forge-catalog-routes-v2` record that older large readers cannot open,
including after rebuild. The original `quorum.conf` remains the bootstrap.

Run as the installed service user. The example selects slot 2. Set
`SLOT` to the confirmed lost slot. Slots 4 through 6 require the extra
provisioning markers and a committed second triple.

```sh
STATE="$HOME/.local/state"
ROOT="$STATE/forge-team-cache"
BIN="$HOME/.local/bin"
KIT="$HOME/.local/libexec/forge-team-cache"
FORGE="$BIN/forge-service"
CONFIG="$ROOT/quorum.conf"
SLOT=2
PORT=$((19100 + SLOT))
UNIT="forge-team-owner@$SLOT.service"

"$KIT" "$ROOT" "$BIN" volume-check || exit 1
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 "$FORGE" quorum-status "$CONFIG" || exit 1
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 "$FORGE" quorum-capacity "$CONFIG"
```

Require an active two-acknowledgement placement with no pending append or
rebuild, an original voter majority, two healthy pinned survivors in the
affected triple, and space in the 32-entry retired identity history.
Record `GENERATION`, the CONFIG revision and the ordered expected pins.
Set `OLD_PIN` to the `expected_member` for `PORT` even if that member is
down. The capacity command can return a partial report with a nonzero exit
status. Match its generation and revision to status. Resolve any unknown
or inconsistent survivor or pin before continuing.

**Prepare and start the candidate.** Stop only the failed unit. Keep the
pool, original voters and surviving owners running. Preserve any remaining
original files offline. The old port must be unbound and `$ROOT/owner-$SLOT`
must be absent, including links or empty directories.

```sh
systemctl --user stop "$UNIT" || exit 1
NEW_PIN=$("$KIT" "$ROOT" "$BIN" prepare-replacement "$SLOT") || exit 1
printf '%s\n' "$NEW_PIN"
systemctl --user start "$UNIT" || exit 1
```

Preparation provisions a dedicated empty large store, syncs it and rechecks
that the bootstrap and placement cut still match. It returns one raw
64-digit lowercase pin on success. The catalog changes only during
selection. Keep the pin and confirm that the candidate serves it at its
original port using the [direct capabilities check](QUORUM_REPLACE.md#replace-a-large-owner).
The installed unit strictly opens the large payload and index pair. If the
unit has exhausted its restart limit, correct the cause before using
`systemctl --user reset-failed "$UNIT"` and starting it again.

**Select and rebuild.** Set `REBUILD_SPOOL` to a dedicated, existing, empty
canonical absolute directory owned by the service user with mode 0700.
Its filesystem must support `O_TMPFILE` and read-only reopen via procfs.
Allow one additional 128 MiB of coordinator scratch. Keep it separate from
pool and owner scratch, stores and any append coordinator. Allow room for
the rebuilt copy within the installed quota of 1 GiB, 65,536 objects and
262,144 parts. Leave separate space for indexes and filesystem overhead.
[Installed scratch and catalog limits](#install-the-large-profile)

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_CLUSTER_SPOOL_DIR="${REBUILD_SPOOL:?set REBUILD_SPOOL}" "$FORGE" \
  quorum-replace "$CONFIG" "${GENERATION:?set GENERATION}" "$PORT" \
  "${OLD_PIN:?set OLD_PIN}" "$NEW_PIN"
```

Selection advances generation by one. The worker uses verified surviving
copies to restore the selected owner's data. Existing read and publication
requirements still apply during rebuild. If preparation refuses or loses its
reply, preserve any candidate files and inspect the failure and current
placement before proceeding. If selection or rebuild fails or loses its
reply, stop and reap the old coordinator and reread status and expected
pins. If the original generation and pin are still active, resolve the
cause and revalidate the same candidate before retrying. Return an intact
old store to service only after proving the original placement is still
active and no coordinator can publish a selection. After selection keep the
candidate in place. Require `rebuilding` at the expected new generation,
`rebuilding_slot` equal to `SLOT - 1` and the new pin. If needed, start
the same candidate through its installed unit. Resume with the
post-selection generation and exact current `worker_revision` (use `0`
only for a null claim).

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_CLUSTER_SPOOL_DIR="$REBUILD_SPOOL" "$FORGE" \
  quorum-rebuild "$CONFIG" "${REBUILD_GENERATION:?set REBUILD_GENERATION}" \
  "$PORT" "$NEW_PIN" "${WORKER_REVISION:?set WORKER_REVISION}"
```

If the expected new generation is already active, verify completion. For
an unexpected generation, slot or pin, or unavailable catalog status, pause
mutations and reconcile the recorded operation.

**Verify before closing the incident.** Save the worker's coverage report
and check active status at the expected generation, unchanged group order,
the exact new pin at the selected port and no worker claim. Check repair debt
separately and confirm it drains. Strictly restart the candidate and verify
the same pin. Read exact acknowledged artifacts and actions through the
original client endpoint and verify representative large bytes directly on
all assigned pins. For an installed rollout rehearsal, repeat the pinned
readback after a coordinated cold reopen and retain the evidence. A unit
start or a successful rebuild line alone does not establish these results.
[Large owner verification guide](VERIFICATION.md#recover-a-large-owner-volume)

## Budget and qualify

The units cap the pool and its two workers together at 1,536 MiB, each
owner at 512 MiB and each voter at 768 MiB where the user memory
controller is available. The ceilings total 5,376 MiB with three owners and 6,912 MiB with six.
Start with 8 GiB of RAM for the initial lab and allow at least
10 GiB of RAM for the expanded profile. Measure RSS and page cache under the
intended load.
The standard pool's **32 MiB per worker** second-hit RAM cache accounts for
resident payload only. Transport, metadata, allocator overhead and
file cache need separate headroom. An aggregate cgroup OOM can interrupt
the whole endpoint.

Each owner has a 1 GiB byte quota, 65,536 object slots and 262,144 part
slots. etcd has a 256 MiB backend quota, periodic one-hour compaction
and retention of five WAL and snapshot files per voter. These limits
leave index overhead, filesystem metadata, journal output, retained
history and space used during recovery. Monitor volume free space and
etcd alarms. Catalog receipt and action limits can refuse writes before
owners reach their byte quotas. Plan capacity using both tiers.

Run `bash deploy/team/test-kit.sh` on Linux for offline command and
refusal checks with local stubs. Run `bash deploy/team/test-large-extra-start.sh`
as an unprivileged Linux user to check cold-start ordering with a stub user
manager. These tests start no real services. The user-unit syntax check
above and the workspace exercise qualify different parts of the setup.

A disposable ARM64 Linux guest ran bootstrap and the role commands as
an unprivileged user with etcd 3.7.5. After enrollment and after individual
and full backend reopens, the pinned health report showed generation 1,
two acknowledgements, three healthy owners and zero repair tickets.
This run used a 768 MiB ext4 image and a control service binary with
SHA-256 `18fafd55a1217396267a25044e1f43fc74fb488cce8a1f9259f158778564b1ad`.
It ran the role executables directly under a disposable harness.
A fresh repeat also prepared and activated the equal-weight second
triple with the original single control router still running. Generation
2 reported both ordered triples, six healthy pins and zero debt after
reopening the control router and the added owners. The bootstrap file
hash stayed the same. The catalog was empty during the append, so this
run transferred no artifacts. Systemd supervision, the pool and live
capacity sampling require verification with the integrated release. Independent machines, sustained
tail latency and refusals, physical I/O cost, and recovery under
device loss remain [production gates](PRODUCTION.md).
