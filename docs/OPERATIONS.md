# Operating the single-owner Helm release

The chart runs one Rust REAPI owner in one Linux StatefulSet pod with a dedicated POSIX filesystem. The gRPC listener binds to pod loopback on port 9092. The headless Service provides StatefulSet identity. Use a loopback port-forward to the named pod for trusted clients. Treat anyone with access to that listener as a cache writer. Keep a separate release and volume for each trust boundary.

The [chart quick start](../deploy/helm/forge-cache/README.md#local-quick-start) covers image loading and initial installation. Use the service image built from the matching checkout and pin it by digest for a controlled rollout. The operator procedures here assume a Bash shell, Helm 3 and Kubernetes 1.27 or newer.

## Storage limits and retention

For a fresh generated claim, select a filesystem-backed StorageClass with working file locks and durable sync. Use a volume sized for the configured segment and action-byte quota, redb pages and temporary space, filesystem overhead and free-space margin. An example values file for a compatible Kubernetes 1.29+ CSI driver follows.

```yaml
storage:
  size: 16Gi
  accessMode: ReadWriteOncePod
  reserveMiB: 8192
cache:
  maxMiB: 8192
  maxObjects: 65536
  maxParts: 262144
  retention: second-chance
inventory:
  enabled: true
```

- `maxMiB` charges the segment length, including unpublished tails, plus live action bytes. Each action uses one object slot and one part slot. Every CAS object uses an object slot, and repeated references count individually against the part budget. Lowering any quota below committed usage or charged segment length can prevent reopening. Restore the last working quotas before planning reclamation.
- `reserveMiB` validates the difference between the generated PVC request and `maxMiB` at render time. An operator must measure physical space and choose a useful reserve. Kubernetes provisioning and the filesystem determine actual capacity. The default 1 MiB reserve preserves the chart's existing strict inequality.
- Kubernetes `ReadWriteOncePod` restricts a compatible CSI volume to one pod. It requires support from the driver and its CSI sidecars. The default `ReadWriteOnce` can allow multiple pods on a single node, so keep the claim dedicated and protect the original segment and index from replacement. For a supplied claim, select and verify its access mode outside the chart. [Kubernetes CSI requirements](https://kubernetes.io/blog/2023/12/18/read-write-once-pod-access-mode-ga/)
- Retention defaults to `off`. `fifo` and `second-chance` opt into experimental bounded replacement of unpinned CAS objects. A replacement can evict a prior blob before the new put commits. Both policies protect direct action outputs. A cache dominated by pinned outputs can still refuse writes. FIFO and popularity state are rebuilt on restart. Enable either policy only when the workload can tolerate misses. [Native retention behavior and limits](decisions/0005-offline-eviction.md#opt-in-owner-retention)
- Retention and explicit ownership tracking both require `maxParts` of at most 262,144 and audit the store before listening. Action fanout and total dependency caps still apply. A serving store can exceed those audit bounds. If the new policy fails to start, restore the previous settings and preserve the store. [Ownership and dependency limits](decisions/0005-offline-eviction.md#live-ownership-inspection)

Treat the claim template and existing claim name as fixed for the lifetime of a release. Follow the CSI driver's PVC expansion procedure for an existing volume. Verify the realized capacity before increasing `cache.maxMiB`. The chart still checks the original generated template request. Plan a separate release and dedicated claim for a different StorageClass, claim template or existing claim name. Carry forward the complete known-good store only after stopping the old owner and verifying the volume handoff.

## Adding a group while serving

Use [the live expansion procedure](LIVE_GROWTH.md) for a local strict router with standard owners and inventory enabled. Verify the target volumes first and keep the existing listener and owners running. The single-owner Helm chart does not manage sharded placement or coordinate this operation.

## Reopening a volume

1. Identify the intended claim and bound PV. Confirm the previous owner has stopped and the volume has detached where applicable. For release `build`, the generated claim is `data-forge-build-0`. The chart requests `Retain` on both StatefulSet deletion and scale-down. Reinstalling the same release can reopen the retained claim. A supplied claim is managed independently. Record claim identity, storage class, access mode and capacity before uninstall or reattachment.
2. Keep `payload.v1.seg` and `index.v1.redb` together. Keep sufficient volume space, the last working quotas, and write access for UID/GID 1000. Use a fresh volume for an intentional cold cache or when moving from the Node format. Avoid copying a live store or mixing files from different revisions.
3. Set `storage.requireExistingStore: true` when the rollout must reopen an initialized volume. A read-only init container checks for two readable regular files and a nonempty index. The segment may be empty. The chart also sets `FORGE_REQUIRE_EXISTING_STORE=1` on the owner for every process start, including restarts within the same pod. The image must supply `/bin/sh` and a binary with native strict-open support. An older image can ignore the variable and provide only the init check. A standard owner fails strict startup if its persisted member ID is missing. Confirm the intended claim independently, since a different valid volume or a coordinated rollback can satisfy local store checks. [Volume recovery](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store)
4. Verify a known action and its exact output bytes before resuming client traffic. Use the [synthetic restore check](#verify-restored-data) to exercise both parts of this contract.

Keep the old owner stopped during maintenance. In particular, avoid force-deleting a pod whose node is unreachable. Establish that the writer is dead and the volume fenced before replacement. [Kubernetes StatefulSet pod identity and force deletion](https://kubernetes.io/docs/tasks/run-application/force-delete-stateful-set-pod/)

To rehearse pod replacement and claim retention with synthetic blobs, use the [offline K3s lab](K3S_REOPEN.md#single-node-chart-reopen) only in its disposable guests. Its offline verifier compares the original and replacement pod identities, the PVC and PV binding, and the reported exact-byte checks. For an operator-managed release, record the intended binding independently and verify known output bytes before bringing clients back.

## Inventory and metrics

Set `inventory.enabled: true` to bind an HTTP listener on `127.0.0.1:9093` inside the pod. A custom `inventory.port` accepts 1024–65535 except 9092. Use the configured port as the remote port in the tunnel. The dashboard is at `/`, paged inventory at `/api/inventory`, and Prometheus text at `/metrics`. With retention off, set `inventory.trackOwners: true` to enable `/api/ownership?hash=<sha256>`. Retention enables ownership internally when it runs with inventory.

```bash
namespace=default
kubectl -n "$namespace" port-forward --address 127.0.0.1 pod/forge-build-0 9093:9093
```

With that terminal open, use `curl -fsS http://127.0.0.1:9093/metrics` or open the local dashboard. Observe batch read outcomes, ByteStream sharing and upload queue timing. With retention enabled, observe the item outcomes and candidate work alongside client latency and refused writes. Counters reset with the process. Monitor actual filesystem free space and process memory independently. Indexed bytes and gaps describe the committed segment revision, while filesystem usage includes overhead and unpublished bytes. Inventory reports metadata and does not verify stored payloads. [Read metrics](decisions/0004-rust-reapi.md#local-read-metrics), [upload queue timing](decisions/0004-rust-reapi.md#upload-queue-timing), [retention counters](decisions/0005-offline-eviction.md#measuring-replacement-under-load)

The loopback inventory listener contains artifact and ownership metadata. Use a trusted local tunnel. The chart creates no scrape Service, scrape annotation or metrics ingress.

## Rollout and failure recovery

Schedule downtime for a single owner. Keep clients disconnected while making changes and checking recovered content. Record the current deployed revision from `helm history`, the image digest, the expected claim and bound PV, and their UIDs where available. Use a known-good snapshot of the stopped store for a data rollback. A Helm rollback restores the pod template and settings.

### Preflight both revisions

Prepare `owner.yaml` with the full intended settings and a pinned image that supports native strict reopen. For upgrades from an older chart, carry forward the existing overrides you intend to preserve. Set `known_good_revision` to the recorded working Helm revision. Save the following outputs in a private, fresh directory.

From the repository root, use the [locked Cargo cache](TOOLING.md#offline-helm-checks)
for the Rust storage preflight.

```bash
set -euo pipefail
release=build
namespace=default
chart=deploy/helm/forge-cache
kube_version=1.29.0 # Use the target cluster version.
evidence=$(mktemp -d)
values=(-f owner.yaml --set storage.requireExistingStore=true)

helm get manifest "$release" -n "$namespace" --revision "$known_good_revision" > "$evidence/known-good.yaml"
for state in true false; do
  helm template "$release" "$chart" -n "$namespace" --is-upgrade --kube-version "$kube_version" \
    "${values[@]}" --set "lifecycle.maintenance=$state" > "$evidence/maintenance-$state.yaml"
  cargo run --locked --offline --manifest-path native/Cargo.toml --no-default-features \
    --example helm-check -- storage "$evidence/known-good.yaml" "$evidence/maintenance-$state.yaml"
done
```

The offline preflight compares the generated claim template or supplied claim name and rejects an unsafe generated claim retention policy. Use manifests for the same release and namespace, especially older charts that omit namespace from their manifest. Compare the output with the live claim binding before proceeding. Helm's offline renderer has no view of current bindings.

### Stop, inspect and resume

The chart sets `lifecycle.terminationGracePeriodSeconds` to 45 by default and accepts 35 through 300. It runs `forge-service` directly as PID 1 so an image with native SIGTERM handling can drain gRPC for up to 30 seconds. The grace period leaves time for that drain and is a Kubernetes upper bound before forced termination. Synchronous storage work can delay readiness or process exit beyond the transport deadline. A pending SIGTERM is checked after startup work before announcing service. Repeated SIGTERM does not reset the deadline. Older images may stop without draining. Treat interrupted writes as uncertain and verify their outcomes before retrying.

Set `lifecycle.maintenance=true` to request zero replicas. Once the old pod has terminated, no Forge pod is Ready or serving the claim. Leave startup and readiness probes enabled for the resumed owner. Never attach a maintenance process until the old pod is gone and the volume is fenced or detached as required by the driver.

```bash
pod="forge-${release}-0"
claim="data-forge-${release}-0" # Substitute storage.existingClaim for a supplied volume.
claim_binding() {
  kubectl -n "$namespace" get pvc "$claim" -o jsonpath='{.status.phase}{" "}{.metadata.uid}{" "}{.spec.volumeName}'
}
binding=$(claim_binding)
[[ $binding =~ ^Bound\ [^[:space:]]+\ [^[:space:]]+$ ]]

helm upgrade "$release" "$chart" -n "$namespace" --reset-values "${values[@]}" --set lifecycle.maintenance=true
old_pod=$(kubectl -n "$namespace" get pod "$pod" --ignore-not-found -o name)
if [[ -n $old_pod ]]; then
  kubectl -n "$namespace" wait --for=delete "$old_pod" --timeout=5m
fi
[[ $(kubectl -n "$namespace" get statefulset "forge-$release" -o jsonpath='{.spec.replicas}') == 0 ]]
remaining_pod=$(kubectl -n "$namespace" get pod "$pod" --ignore-not-found -o name)
[[ -z $remaining_pod ]]
[[ $(claim_binding) == "$binding" ]]
```

At this point, inspect or snapshot the stopped volume with the prescribed driver procedure. Keep the payload and index from the same stopped revision. If restoring a snapshot, validate it on a dedicated volume in a separate release with `storage.requireExistingStore=true`. Record and verify that release's own claim binding.

When the original claim is ready, resume the owner with the preflighted values.

```bash
[[ $(claim_binding) == "$binding" ]]
helm upgrade "$release" "$chart" -n "$namespace" --reset-values "${values[@]}" --set lifecycle.maintenance=false
kubectl -n "$namespace" rollout status "statefulset/forge-$release" --timeout=5m
[[ $(claim_binding) == "$binding" ]]
kubectl -n "$namespace" exec "$pod" -c cache -- forge-service check
```

Readiness runs `forge-service check` every 15 seconds. The command gives a loopback FindMissingBlobs call two seconds including connection setup. A valid hit or miss proves the gRPC metadata path answered. Readiness can fail under saturation and can pass while writes are fenced after a segment I/O error. There is no liveness probe. To set a startup deadline, choose `probes.startupFailureThreshold` from 1 to 720 with five-second probe intervals. Size the window above measured worst-case reopen and audit time. If the deadline is too short, Kubernetes can repeatedly restart an otherwise recoverable owner. The default 0 leaves startup probing disabled.

For a stalled rollout, inspect pod events, claim binding and current and previous logs.

```bash
pod="forge-${release}-0"
claim="data-forge-${release}-0" # Substitute storage.existingClaim for a supplied volume.
helm history "$release" -n "$namespace"
kubectl -n "$namespace" describe pod "$pod"
kubectl -n "$namespace" describe pvc "$claim"
kubectl -n "$namespace" logs "$pod" -c cache
kubectl -n "$namespace" logs "$pod" -c cache --previous
```

| Observation | Checks and recovery |
| --- | --- |
| Pending pod or claim | Check StorageClass, topology, free provisioning capacity, node selection and attachment events. For an existing claim, confirm it is bound to the intended PV and that no old writer still has the volume. |
| Image pull failure | Confirm the intended image digest or preload on the selected node, the pull policy and any configured existing pull secret. |
| `Init:CrashLoopBackOff` with store guard enabled | Read `kubectl -n "$namespace" logs "$pod" -c require-existing-store`. Inspect the expected file and volume binding. Keep both original files intact. |
| Cache exits after a successful init with the store guard enabled | Read the current and previous `cache` logs for a native open or missing identity error. Verify the bound PV and the stopped store pair before retrying. Preserve the files while investigating a legacy owner or wrong volume. |
| Cache exits or audit restarts | Compare the configured budgets and policy with the previous revision, check event and termination details for `OOMKilled`, and check logs for a store-open error. Restore the working template if the new configuration caused the failure. |
| `uncertain index commit` or `retention state unavailable` | Preserve both files and inspect storage health and prior logs. The owner exits and the supervisor reopens the store. Check recovered presence and bytes before retrying writes. Escalate repeated failures before changing storage. |
| Readiness passes but writes fail | Compare client errors and physical free space with logical byte, object and part limits. Capacity refusal can persist when outputs are pinned. After a segment I/O error, fix the device or free space outside the store, then restart the owner and audit any charged unpublished tail through [offline maintenance](decisions/0005-offline-eviction.md). |

### Roll back a failed revision

Confirm that the known-good image can reopen the store format on disk. When strict reopening is required, check that the rollback manifest sets the owner environment variable and that its image supports it. Keep the release in maintenance while preparing a compatible revision if the saved revision lacks either part of the guard. If an upgrade migrated the disk format or made its provenance unclear, validate a separate restore using the paired snapshot.

For a compatible rollback, set `failed_revision` from `helm history` and compare its recorded manifest against the saved rollback target. The rollback to a serving revision resumes the owner. Keep clients disconnected until the binding and content checks pass.

```bash
helm get manifest "$release" -n "$namespace" --revision "$failed_revision" > "$evidence/failed.yaml"
cargo run --locked --offline --manifest-path native/Cargo.toml --no-default-features \
  --example helm-check -- storage "$evidence/failed.yaml" "$evidence/known-good.yaml"
[[ $(claim_binding) == "$binding" ]]
helm rollback "$release" "$known_good_revision" -n "$namespace"
kubectl -n "$namespace" rollout status "statefulset/forge-$release" --timeout=5m
[[ $(claim_binding) == "$binding" ]]
```

If the StatefulSet still waits on the failed pod, inspect the controller's desired revision and the pod's `controller-revision-hash`. Verify that the template was restored and the pod belongs to the failed revision before deleting that pod normally and repeating the rollout check. Keep the volume dedicated to the single owner. Cache entries already evicted by retention remain absent after rollback. [Kubernetes StatefulSet rollback behavior](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#forced-rollback)

### Verify restored data

On a disposable cache, use a pinned Bazel 7.6.1 installation and a synthetic copy action. Open a port-forward to the ready pod in a separate terminal as in the [chart quick start](../deploy/helm/forge-cache/README.md#local-quick-start). Set up this workspace and seed it before the rollout. Keep the shell and workspace for both checks.

```bash
set -euo pipefail
fixture=$(mktemp -d)
printf '%s\n' 'workspace(name = "restore_drill")' > "$fixture/WORKSPACE"
printf '%s\n' 'genrule(name = "copy", srcs = ["in"], outs = ["out"], cmd = "cp $< $@")' > "$fixture/BUILD"
printf '%s\n' 'Forge cache synthetic restore drill v1' > "$fixture/in"

replay() (
  cd "$fixture"
  phase=$1
  upload=$2
  bazel --ignore_all_rc_files --batch --output_user_root="$fixture/user" \
    --output_base="$(mktemp -d "$fixture/output-$phase.XXXXXX")" build \
    --noenable_bzlmod --repository_disable_download --color=no --noshow_progress \
    --disk_cache= --remote_download_outputs=all --noexperimental_remote_cache_async \
    --remote_cache=grpc://127.0.0.1:9092 --remote_upload_local_results="$upload" //:copy \
    2>&1 | tee "$fixture/$phase.log"
  cmp in bazel-bin/out
)

replay seed true
replay before false
grep -Eq '(^|[^0-9])1 remote cache hit\b' "$fixture/before.log"
```

Reopen the loopback port-forward after each owner replacement. Run `replay upgraded false` and require `grep -Eq '(^|[^0-9])1 remote cache hit\b' "$fixture/upgraded.log"`. After rollback or a separate snapshot restore, repeat with `replay restored false` and check `"$fixture/restored.log"` for the same hit. Each replay uses a fresh output base and compares bytes. With uploads disabled, a fallback local build cannot repopulate the cache and is rejected by the hit check.

## Verification

Run the [offline chart checks](../deploy/helm/forge-cache/README.md#offline-checks)
with Helm 3 on `PATH`. The Rust example lints and renders without a cluster,
verifies both claim forms and maintenance state, exercises storage preflight
through stop, resume and rollback manifests, and runs the rendered restore
check against disposable store-file fixtures.

Before depending on a storage driver, run the restore drill on a disposable Kubernetes cluster. Exercise good and bad quota rollouts, an in-flight RPC during termination, claim retention on uninstall and recovery after reattachment. Where using `ReadWriteOncePod`, verify the driver refuses a competing test pod for the claim. Record image revisions, driver, volume type, quotas, signal-to-exit time and time to a verified hit. The offline checks cover manifest behavior and store-file refusal. Kubernetes shutdown timing, CSI behavior and sustained workload operation require separate verification.
