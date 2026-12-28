# Rehearse executable rollback and stopped restore

Run this on a disposable Linux host or VM with an unprivileged account
that owns only this trial. Use the installed **standard two-ack** kit,
three etcd 3.7.5 voters, three standard owners and the original active
generation 1 placement. The fixture requires all three replicas to
verify at each checkpoint. Keep maintenance, format changes, additional
owner triples, gap reuse and external clients out of the trial. This
procedure uses the default state path on one filesystem with no mount
at or below the state root. Confirm there are no nested mounts or team volume-policy markers before
starting. Do not run it on a shared cache.

| Checkpoint | Executable and state | Early canaries | Late canaries |
| --- | --- | --- | --- |
| A | Bundle A, original volumes, before capture | Exact hit | Absent |
| B | Bundle B, original volumes, after new acknowledgements | Exact hit | Exact hit |
| Rollback | Bundle A, original volumes | Exact hit | Exact hit |
| Restore | Bundle A, verified pre-upgrade copy | Exact hit | Absent |

The Bazel witness has six actions. The late variant changes only
`admin.bundle` and `admin.sources`. An absent late variant therefore
runs those two actions locally with uploads disabled. The other four
must hit. A separate pair of REAPI canaries uses quorum-probe IDs 1 and
2, each with a file, stdout and stderr. Every expected hit requires a
fresh exact action and all three payloads at the router, plus verified
bytes directly at each of the three original pinned owners. On restore,
the late REAPI action and all three payloads must be absent at the router,
and the payloads must be absent at every owner. Direct owner checks cover
the probe corpus. Bazel separately validates its materialized outputs
and execution evidence from a new output base on every replay.

## Prepare on each architecture

Repeat independently on Linux ARM64 (`uname -m` is `aarch64`) and
x86-64 (`x86_64`). Check that the service and probe executables are ELF files for the recorded
architecture. Use native Rust and C tools and standalone Bazel
7.6.1 for the matching architecture. Record `uname -m`, `rustc -vV`,
Bazel version, both Git revisions and all artifact checksums. Use the same
A/B source revisions and this witness on both architectures, with separate
test users, stage directories and data. Keep etcd/etcdctl and the host
settings unchanged across the three executable starts. Build offline
before beginning the outage. Set `REHEARSAL` to the absolute path of the
checkout containing this guide. From that checkout, one bounded build
compiles the existing probes for the current native architecture.

```bash
cargo build --locked --offline --release --jobs 1 \
  --manifest-path native/service/Cargo.toml --example bazel-evidence --example quorum-probe
```

Set `A`, `B`, `BAZEL`, `BAZEL_EVIDENCE`, `QUORUM_PROBE` and `BACKUP`
to canonical absolute paths. The latter is a private backup parent
with enough capacity for a complete stopped copy. Check free space on
both filesystems against the [copy limits](TEAM_RESTORE.md#refusals-and-cost)
and keep room for the original and restored state side by side. Use a
default-path standard installation from clean checkout A and prepare
both seven-file bundles using [Prepare two matching
bundles](TEAM_UPGRADE.md#prepare-two-matching-bundles). Unset `FORGE_TEAM_PROFILE` and set `LC_ALL=C`
before generating `bundle.sha256`. Keep `STAGE`, the file list and
the three bundle functions from [Stop and install B](TEAM_UPGRADE.md#stop-and-install-b)
in the same shell. Define the functions only at this point. Defer the
exchange until after capture. Confirm exact installed A with
`check_team_bundle "$STAGE/A"`. Preserve the known artifact provenance
and the manifest outside the installed cache. A checksum does not
establish compatibility between two builds.

Use Bash with GNU coreutils, jq, iproute2 and a working systemd user
manager. Use a separate local evidence directory. Never resume a
failed witness phase using the same output paths.

```bash
set -euo pipefail
umask 077
export LC_ALL=C
RUN=$(mktemp -d "$BACKUP/forge-recovery.XXXXXXXX")
CHECK=$REHEARSAL/test/team-cache/recovery-check.sh
WITNESS=$REHEARSAL/test/team-cache/recovery-witness.sh
witness() {
  "$WITNESS" --disposable-user "$1" "$RUN" "$BAZEL" "$BAZEL_EVIDENCE" "$QUORUM_PROBE"
}
copy_team() {
  timeout -k 2s 240s env -i PATH=/usr/bin:/bin LC_ALL=C "$BIN/forge-service" team-copy "$@"
}
require_stopped_listener() {
  local listening
  listening=$(ss -H -ltn 'sport = :19000')
  [[ -z $listening ]]
}
wait_observation() {
  local label=$1 attempt left deadline=$((SECONDS + 60))
  shift
  for attempt in {1..12}; do
    left=$((deadline - SECONDS))
    ((left > 0)) || return 1
    if timeout -k 2s "$left" "$@" >"$RUN/$label.$attempt.out" 2>"$RUN/$label.$attempt.err"; then
      return 0
    fi
    sleep 1
  done
  return 1
}
before_pool() {
  timeout -k 2s 15s systemd-analyze --user verify \
    "$UNITS/forge-team-backend.target" "$UNITS/forge-team-pool.service" >"$RUN/$1.units" 2>&1
  timeout -k 2s 75s systemctl --user daemon-reload
  timeout -k 2s 75s systemctl --user start forge-team-backend.target
  wait_observation "$1.check" "$KIT" "$ROOT" "$BIN" check
  require_stopped_listener
  witness "$1"
}
check_running_bundle() {
  local bundle=$1 label=$2 pid again unit
  for unit in forge-team-pool.service forge-team-owner@{1,2,3}.service; do
    pid=$(timeout -k 1s 3s systemctl --user show "$unit" --property=MainPID --value)
    [[ $pid =~ ^[1-9][0-9]*$ ]] || return 1
    timeout -k 1s 10s cmp -s -- "$bundle/forge-service" "/proc/$pid/exe" || return 1
    again=$(timeout -k 1s 3s systemctl --user show "$unit" --property=MainPID --value)
    [[ $pid == "$again" ]] || return 1
    printf '%s %s\n' "$unit" "$pid"
  done >"$RUN/$label.executables"
}
start_pool() {
  local checkout=$1 label=$2 bundle=$3
  timeout -k 2s 75s systemctl --user start forge-team-pool.service
  wait_observation "$label.ready" "$checkout/team-cache" status || return 1
  check_running_bundle "$bundle" "$label"
}
"$CHECK" bundle "$STAGE"
witness init
```

The bundle check requires exactly the named executable, wrapper and
five units in both directories, all regular and nonempty, and matching
the complete manifest. Use two distinct Forge executables. The Linux witness requires the installed
standard bootstrap and debt-free original route. Use the current
matching checkout's `team-cache status` and the current pool invocation
logs to confirm readiness after every start. Resolve ambiguous writes
before stopping. On mismatch or timeout preserve state and evidence,
keep the pool stopped if it has not started, and diagnose before any
further transition. Do not blindly replay mutation commands.

## Capture the stopped A cut

With A healthy, seed just the early canaries, then verify both variants.
Keep other clients disconnected. Stop A while the service, voters and
owners still match the captured identity. The operator must exclude
concurrent starts throughout copying and any later rename.

```bash
wait_observation a.ready "$A/team-cache" status
check_running_bundle "$STAGE/A" a
witness seed-a
witness a
"$A/team-cache" stop >"$RUN/a.stop"
require_stopped_listener
COPY=$RUN/pre-upgrade-cut
copy_team capture "$ROOT" "$COPY" >"$RUN/capture.json"
EXPECTED=$(jq -er '.sha256 | select(test("^[0-9a-f]{64}$"))' "$RUN/capture.json")
copy_team verify "$COPY" "$EXPECTED" >"$RUN/archive-before.json"
```

Keep `EXPECTED` in the external trial record and the archive immutable.
Do not change permissions inside the archive since its digest covers
modes. The following negative uses a second, deliberately incomplete
tree containing only the two top-level files. A timeout or a generic
error does not qualify as the expected refusal.

```bash
mkdir -m 700 "$RUN/incomplete"
install -m 0600 "$COPY/bootstrap.complete" "$COPY/quorum.conf" "$RUN/incomplete/"
rc=0
copy_team restore "$RUN/incomplete" "$EXPECTED" "$RUN/must-not-exist" \
  >"$RUN/incomplete.out" 2>"$RUN/incomplete.err" || rc=$?
printf '%s\n' "$rc" >"$RUN/incomplete.exit"
[[ $rc == 1 && ! -s $RUN/incomplete.out &&
   ! -e $RUN/must-not-exist && ! -L $RUN/must-not-exist ]]
grep -F 'all enrolled owner directories are required' "$RUN/incomplete.err"
```

## Upgrade and roll back in place

The root and all original volumes remain attached. The evidence checker
compares their device and inode pairs across A, B and rollback. Each
stopped exchange checks the installed files and verifies the user units.
Use only the current matching checkout for stop and readiness checks.
The bounded readiness retries run only observations. The backend
checkpoints compare the known voters, exact ordered pins,
bootstrap and inventories before the pool binds again.

```bash
state_inode=$(stat -c '%d:%i' -- "$ROOT")
"$CHECK" bundle "$STAGE"
check_team_bundle "$STAGE/A" && install_team_bundle "$STAGE/B" || exit 1
check_team_bundle "$STAGE/B"
before_pool backend-b
start_pool "$B" b "$STAGE/B"
witness seed-b
witness b

# Complete the compatibility and current-state gate in TEAM_UPGRADE.md
# before proceeding. This rehearsal requires the original route.
"$B/team-cache" stop >"$RUN/b.stop"
require_stopped_listener
"$CHECK" bundle "$STAGE"
check_team_bundle "$STAGE/B" && install_team_bundle "$STAGE/A" || exit 1
check_team_bundle "$STAGE/A"
[[ $(stat -c '%d:%i' -- "$ROOT") == "$state_inode" ]]
before_pool backend-rollback
start_pool "$A" rollback "$STAGE/A"
witness rollback
```

On A, both sets must still hit and the B inventory must match. A
strict-open failure is a failed executable rollback. A snapshot restore
would discard the B acknowledgements and cannot make this check pass.

## Restore the pre-upgrade cut

Stop A again and verify the listener is unbound. Keep the newer state
intact at a new sibling path. Use an absent sibling as the restore
destination and verified same-filesystem renames only. Do not bootstrap,
mix roots, or bring up the original and restored catalogs together. If
a rename or strict reopen fails, leave all names in place and the pool
stopped pending diagnosis.

```bash
"$A/team-cache" stop >"$RUN/rollback.stop"
require_stopped_listener
preserved=$ROOT.post-upgrade.${RUN##*/}
restored=$ROOT.pre-upgrade.${RUN##*/}
[[ ! -e $preserved && ! -L $preserved && ! -e $restored && ! -L $restored ]]
copy_team restore "$COPY" "$EXPECTED" "$restored" >"$RUN/restore-copy.json"
copy_team verify "$restored" "$EXPECTED" >"$RUN/restored-staging.json"
[[ $(stat -c '%d' -- "$ROOT") == "$(stat -c '%d' -- "$restored")" ]]
restored_inode=$(stat -c '%d:%i' -- "$restored")
mv --no-clobber -T -- "$ROOT" "$preserved"
[[ ! -e $ROOT && ! -L $ROOT && $(stat -c '%d:%i' -- "$preserved") == "$state_inode" ]]
mv --no-clobber -T -- "$restored" "$ROOT"
[[ ! -e $restored && ! -L $restored && $(stat -c '%d:%i' -- "$ROOT") == "$restored_inode" ]]
copy_team verify "$ROOT" "$EXPECTED" >"$RUN/activated.json"
before_pool backend-restore
start_pool "$A" restore "$STAGE/A"
witness restore
"$A/team-cache" stop >"$RUN/restore.stop"
require_stopped_listener
copy_team verify "$COPY" "$EXPECTED" >"$RUN/archive-after.json"
"$CHECK" evidence "$RUN"
```

Keep the archive, both state trees and a private receipt with the
results. The earlier inventory and all early canaries must match. The
late action closures and payloads were acknowledged only on the newer
tree and must be absent from the selected earlier cut. The immutable
archive digest must match after the trial. The checker reconciles
the checkpoint receipts, requires the incomplete-copy destination to
remain absent and compares the original and restored filesystem IDs.
Review the running executable, seed, backend and clean-stop records
before accepting the installed result. Keep the complete evidence
together with the checker verdict.

For each architecture report time from stopped service to first exact
hit, failures and timeouts, successful builds, remote hits and local
executions, the archive's logical bytes and restored canary coverage.
When measuring operating cost, report observed workload and charges per
successful build. Keep filesystem allocation, device write counters and
compute time separate. This is a loopback fixture. Power loss, sustained
load, multiple hosts and cost claims need separate evidence.

## Portable controls

The native Linux verification job runs these offline controls. Both
installed trials still require separate runs on disposable hosts.

```sh
bash test/team-cache/test-recovery-check.sh
```

The fixture uses synthetic receipts and file bundles. It runs the witness
receipt writer with a stubbed probe and requires the numeric port names
used by the live collector. It rejects incomplete or altered bundles,
incorrect rollback and restore observations, incomplete inventory, rows
modified after the inventory cut, wrong owner identity, changed copy receipts
and a leftover restore destination. It uses neither installs nor service calls.
