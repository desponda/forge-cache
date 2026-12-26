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
