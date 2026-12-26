# Rehearse the Forge team cache with Bazel

Use a disposable Linux host or VM and an unprivileged test user that owns
only this cache. The kit uses fixed loopback ports and user-unit names.
Never run the outage or restart steps against a shared cache. Reserve the
[space and memory for six owners](TEAM_CACHE.md#budget-and-qualify).
Use matching Forge binaries from the checkout, etcd and etcdctl 3.7.5,
and installed standalone Bazel 7.6.1. The fixture has no external build
dependencies.

The three-job ARM64 guest run invoked the kit's role commands directly under
a test harness. It exercised the shared pool, one owner outage, repair, live
append and strict reopen. The steps below use installed systemd user units
and exercise their wiring and supervision as part of a separate rehearsal.

## 1. Seed and verify the dedicated cache

Follow [Provision once](TEAM_CACHE.md#provision-once) from a fresh test state.
Use the same Bash shell, with its `team_cache` function. Wait for the current
pool readiness line and require active generation 1, three healthy owners,
two acknowledgements, complete capacity samples and zero pending repairs.

Set `BAZEL` and `BAZEL_EVIDENCE` to absolute executable paths. Use the
`bazel-evidence` built from the same checkout as the service. The
[first-build trial](FIRST_BUILD.md#try-forge-cache) builds that example.

```bash
umask 077
lab=$(mktemp -d "${TMPDIR:-/tmp}/forge-team-accept.XXXXXXXX") || exit 1
lab=$(cd "$lab" && pwd -P) || exit 1
mkdir "$lab/home" "$lab/tmp" || exit 1
"${BAZEL_EVIDENCE:?set the absolute path to bazel-evidence}" fixture "$lab" || exit 1
label=${lab##*/}
for app in admin shop isolated shared; do
  printf '// %s %s original\n' "$label" "$app" > "$lab/fixture/$app.js" || exit 1
done

build_phase() {
  local phase=$1 upload=$2
  shift 2
  [[ ! -e "$lab/$phase" && ! -e "$lab/$phase.json" && ! -e "$lab/$phase.build.log" ]] ||
    return 1
  (
    cd "$lab/fixture" || exit 1
    env -i HOME="$lab/home" TMPDIR="$lab/tmp" PATH=/usr/bin:/bin LC_ALL=C \
      timeout -k 5s 90s "${BAZEL:?set the absolute path to standalone Bazel}" \
      --ignore_all_rc_files --batch --host_jvm_args=-Xmx512m \
      --output_user_root="$lab/user" --output_base="$lab/$phase" build \
      --noenable_bzlmod --repository_disable_download --jobs=3 \
      --noexperimental_remote_cache_async --noremote_cache_compression \
      --remote_cache=grpc://127.0.0.1:19000 --remote_download_outputs=all \
      "$upload" --output_groups=+source_index \
      --execution_log_json_file="$lab/$phase.json" //:all
  ) >"$lab/$phase.build.log" 2>&1 || return 1
  if grep -Eiq 'error:|fatal:|warning:.*(cache|rpc|upload|remote)|fallback.*local|local.*fallback|falling back to local' \
      "$lab/$phase.build.log"; then
    printf 'Inspect cache diagnostics in %s\n' "$lab/$phase.build.log" >&2
    return 1
  fi
  "$BAZEL_EVIDENCE" verify "$lab" "$phase" --index "$@"
}

build_phase cold --remote_upload_local_results \
  admin.bundle admin.sources shop.bundle shop.sources isolated.bundle isolated.sources &&
build_phase warm --noremote_upload_local_results
```

Require zero remote hits and six local executions on cold, then six remote
hits on warm. The fixture verifier checks each action and the exact bytes of
all six materialized outputs. Stop on a refusal and keep the logs. A prior
guest attempt failed the cold upload check with metadata RPC limits despite
the workload using small artifacts. A successful Bazel exit alone does not
qualify a build. Keep the logs and paths private.

## 2. Lose one test owner, then verify repair

Only in the disposable kit, stop owner 1. Preserve its volume. The pool and
remaining roles stay up.

```bash
systemctl --user stop forge-team-owner@1.service
if team_cache check >"$lab/degraded.txt" 2>&1; then
  printf '%s\n' 'Stop the rehearsal: the owner outage was not reported.' >&2
fi
cat "$lab/degraded.txt"
```

Expect `check` to exit nonzero and emit a status report plus incomplete
health and [capacity evidence](QUORUM_CAPACITY.md). Require active generation
1, two responding owners and `complete: false` in the capacity report.
The stopped owner has unknown capacity. Use the reported quota and disk
samples for the two answering owners. An unexpected successful check, an
empty report or a lost voter majority fails this step.

```bash
build_phase degraded-warm --noremote_upload_local_results &&
printf '// %s admin edit\n' "$label" >"$lab/fixture/admin.js" &&
build_phase edited --remote_upload_local_results admin.bundle admin.sources &&
"$HOME/.local/bin/forge-service" explain "$lab/warm.json" "$lab/edited.json" &&
build_phase degraded-edited --noremote_upload_local_results
```

Require six remote hits before the edit, four remote hits and two local
executions on the edit, and six remote hits for the edited replay. The
explanation should name `admin.js` as a changed input. Run `team_cache check`
again and verify a positive catalog-wide repair count before restoring the
owner. This count describes pending tickets across the catalog.

```bash
systemctl --user start forge-team-owner@1.service
team_cache check
```

After readiness, sample one check at a time with a short pause between checks.
Allow up to a minute in this small rehearsal and require all three original
pins, complete capacity observations and zero pending repairs. If convergence
fails, keep state and use [quorum repair diagnostics](QUORUM.md#observe-and-recover-the-shared-repair-backlog).
Do not proceed to growth while debt is outstanding.

## 3. Append a triple and strictly reopen

Keep the original pool running. Follow [Add three owners](TEAM_CACHE.md#add-three-owners-without-stopping-the-pool)
through `prepare-extra`, starting the extra target, and
`quorum-prepare 1 1 19104,19105,19106`. With generation 1 in `copying` and
the expected destination pinned, run:

```bash
build_phase prepared --noremote_upload_local_results &&
team_quorum quorum-grow 1 1 19104,19105,19106 &&
team_cache check
```

Require active generation 2, both ordered triples, all six owners healthy,
complete capacity observations, zero repairs and no prepared destination.
Then run `build_phase expanded --noremote_upload_local_results`. Require six
hits both before and after growth. A successful build while prepared observes
that placement state and does not establish concurrent payload movement.
For per-copy verification, use the [direct owner audit](QUORUM_GROWTH.md#prepare-and-grow).

Stop the test backend only after the build ends. Wait for the pool, six
owners and three voters to stop, then use the original root, bootstrap file
and enabled extra target. The kit's role wrappers enforce strict reopen.

```bash
systemctl --user stop forge-team-backend.target
# Confirm all test roles are inactive before the following start.
systemctl --user start forge-team-backend.target
# Wait for the voters and owners to reopen, then require the full check.
team_cache check &&
systemctl --user start forge-team-pool.service
```

After fresh pool readiness, run `team_cache check` and
`build_phase reopened --noremote_upload_local_results`. Require generation 2,
the same six owners with complete capacity and zero repairs, and six verified
remote hits with the exact edited bytes. Retain the logs and original volumes
for diagnosis. This single-host rehearsal covers process loss and strict
reopen. Separate physical hosts and power-loss behavior require independent
[production verification](PRODUCTION.md#evidence-required-before-release).

## Optional final check: retire one action

Run this only after all acceptance phases above passed, on the disposable
kit, with no build or publisher active. It removes one ActionCache row, so
keep it last: the six-hit assertions above depend on their warm rows. It
does not delete CAS receipts or owner payloads. The commands below use the
same open Bash shell and `team_cache` function from [Provision once](TEAM_CACHE.md#provision-once).
Python 3's standard library is used only to display JSON action rows; no
Python package is needed.

```bash
set -euo pipefail
FORGE="$HOME/.local/bin/forge-service"
CONFIG="$HOME/.local/state/forge-team-cache/quorum.conf"
team_quorum() {
  local verb=$1
  shift
  env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
    "$FORGE" "$verb" "$CONFIG" "$@"
}
team_cache check
team_quorum quorum-inventory actions 16 - >"$lab/actions-before.json"
python3 - "$lab/actions-before.json" <<'PY'
import json, sys
p = json.load(open(sys.argv[1]))
assert p["schema"] == "forge-quorum-inventory-v1" and p["kind"] == "actions"
for i, row in enumerate(p["entries"]):
    print(i, row["sha256"], row["size"], row["mod_revision"], row["charged_bytes"])
print("next_cursor", p["next_cursor"])
PY
```

Review the listed rows and choose one known test action that is no longer
needed. If `next_cursor` is not null, continue the scan as described in
[inventory](QUORUM_INVENTORY.md) and select a row you actually reviewed.
Copy that row's `sha256`, `size`, and `mod_revision` exactly; do not use the
inventory cut revision. Recheck the pool and capacity immediately before the
mutation:

```bash
team_cache check
team_quorum quorum-capacity >"$lab/capacity-before.json"
```

Require `forge-quorum-capacity-v1`, `complete: true`, active generation 2,
no destination and no pending repairs. If any owner or capacity sample is
missing, stop without retiring. Set the values from the reviewed row:

```bash
ACTION_SHA='paste the selected sha256'
ACTION_SIZE='paste the selected size'
ACTION_REVISION='paste the selected mod_revision'
ACTION_CHARGED='paste the selected charged_bytes'
test -n "$ACTION_SHA" && test -n "$ACTION_SIZE" &&
  test -n "$ACTION_REVISION" && test -n "$ACTION_CHARGED"
team_quorum quorum-retire-action "$ACTION_SHA" "$ACTION_SIZE" "$ACTION_REVISION"
team_quorum quorum-capacity >"$lab/capacity-after.json"
team_quorum quorum-inventory actions 16 - >"$lab/actions-after.json"
```

Require the retirement confirmation to name `ACTION_REVISION`. Compare the
before and after JSON: `catalog.actions.used` must decrease by one,
`catalog.action_bytes.used` by exactly `ACTION_CHARGED`, and
`catalog.receipts.used` must stay the same. Require a complete fresh action
scan with the selected `(ACTION_SHA, ACTION_SIZE)` absent. The test kit has
six action rows, so its first page of 16 is complete; for a larger catalog,
follow every cursor before claiming absence. Run `team_cache check` again.
Do not expect filesystem bytes to change: inventory and capacity prove
catalog accounting, while the dedicated [retirement integration test](QUORUM_ACTION_RETIRE.md#verification)
proves that CAS remains readable through both routers and from all three
owners.

If retirement reports `action revision changed`, discard the selection and
repeat inventory review from `-`; do not reuse that revision. For a timeout,
disconnect, incomplete capacity report or placement change, stop and inspect
fresh inventory and capacity before any further action. Never automatically
retry a retirement whose response was lost. Preserve the state and logs if
the outcome is unclear. Do not edit etcd directly.
