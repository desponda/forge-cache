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

Treat the claim template as immutable for an installed StatefulSet. Follow the CSI driver's PVC expansion procedure for an existing volume. Verify the realized claim capacity before increasing `cache.maxMiB`. A change to the StorageClass, generated access mode, claim template, or a switch between generated and supplied storage should use a separately planned release and dedicated claim. Carry forward the complete known-good store only after stopping the old owner and verifying the volume handoff.

## Reopening a volume

1. Identify the intended claim and bound PV. Confirm the previous owner has stopped and the volume has detached where applicable. For release `build`, the generated claim is `data-forge-build-0`. The chart requests `Retain` on both StatefulSet deletion and scale-down. Reinstalling the same release can reopen the retained claim. A supplied claim is managed independently. Record claim identity, storage class, access mode and capacity before uninstall or reattachment.
2. Keep `payload.v1.seg` and `index.v1.redb` together. Keep sufficient volume space, the last working quotas, and write access for UID/GID 1000. Use a fresh volume for an intentional cold cache or when moving from the Node format. Avoid copying a live store or mixing files from different revisions.
3. Set `storage.requireExistingStore: true` when the rollout must reopen an already initialized volume. A read-only init container checks for both readable regular files and refuses symlinks, empty volumes and incomplete pairs. The same image must provide `/bin/sh`, as the repository image does. The native service still validates and locks the store when it opens it. Verify claim identity yourself because two different valid stores can have the same file names.
4. Verify the seeded cache after reopening using a known artifact and action. Prefer a clean output base in a deterministic Bazel project and verify both a remote cache hit and the expected output bytes.

Keep the old owner stopped during maintenance. In particular, avoid force-deleting a pod whose node is unreachable. Establish that the writer is dead and the volume fenced before replacement. [Kubernetes StatefulSet pod identity and force deletion](https://kubernetes.io/docs/tasks/run-application/force-delete-stateful-set-pod/)

## Inventory and metrics

Set `inventory.enabled: true` to bind an HTTP listener on `127.0.0.1:9093` inside the pod. A custom `inventory.port` accepts 1024–65535 except 9092. Use the configured port as the remote port in the tunnel. The dashboard is at `/`, paged inventory at `/api/inventory`, and Prometheus text at `/metrics`. With retention off, set `inventory.trackOwners: true` to enable `/api/ownership?hash=<sha256>`. Retention enables ownership internally when it runs with inventory.

```bash
namespace=default
kubectl -n "$namespace" port-forward --address 127.0.0.1 pod/forge-build-0 9093:9093
```

With that terminal open, use `curl -fsS http://127.0.0.1:9093/metrics` or open the local dashboard. Observe batch read outcomes, ByteStream sharing and upload queue timing. With retention enabled, observe the item outcomes and candidate work alongside client latency and refused writes. Counters reset with the process. Monitor actual filesystem free space and process memory independently. Indexed bytes and gaps describe the committed segment revision, while filesystem usage includes overhead and unpublished bytes. Inventory reports metadata and does not verify stored payloads. [Read metrics](decisions/0004-rust-reapi.md#local-read-metrics), [upload queue timing](decisions/0004-rust-reapi.md#upload-queue-timing), [retention counters](decisions/0005-offline-eviction.md#measuring-replacement-under-load)

The loopback inventory listener contains artifact and ownership metadata. Use a trusted local tunnel. The chart creates no scrape Service, scrape annotation or metrics ingress.

## Rollout and failure recovery

Render and review a full values file before rollout. For upgrades from chart 0.2, carry forward the values you intend to preserve and use the new chart defaults for new settings. With a single owner, any pod-template change interrupts in-flight requests and the tunnel. Choose a downtime window and reconnect after the replacement is Ready.

```bash
release=build
namespace=default
chart=deploy/helm/forge-cache
kube_version=1.29.0 # Use the target cluster version.
helm template "$release" "$chart" -n "$namespace" --kube-version "$kube_version" -f owner.yaml
helm upgrade "$release" "$chart" -n "$namespace" --reset-values -f owner.yaml
kubectl -n "$namespace" rollout status "statefulset/forge-$release" --timeout=5m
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
| Cache exits or audit restarts | Compare the configured budgets and policy with the previous revision, check event and termination details for `OOMKilled`, and check logs for a store-open error. Restore the working template if the new configuration caused the failure. |
| `uncertain index commit` or `retention state unavailable` | Preserve both files and inspect storage health and prior logs. The owner exits and the supervisor reopens the store. Check recovered presence and bytes before retrying writes. Escalate repeated failures before changing storage. |
| Readiness passes but writes fail | Compare client errors and physical free space with logical byte, object and part limits. Capacity refusal can persist when outputs are pinned. After a segment I/O error, fix the device or free space outside the store, then restart the owner and audit any charged unpublished tail through [offline maintenance](decisions/0005-offline-eviction.md). |

To roll back a bad pod template, set `revision` to the known-good revision from `helm history` and run `helm rollback "$release" "$revision" -n "$namespace"`. If the StatefulSet waits on the failed pod after reverting, verify the controller's template was restored and that the affected pod belongs to the failed revision. Delete that pod normally so the StatefulSet recreates it from the good template. Keep the volume dedicated to the single owner throughout. Cache entries already evicted by retention remain absent after rollback. [Kubernetes StatefulSet rollback behavior](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#forced-rollback)

## Verification

Run `python3 scripts/check-chart.py` from the repository root with Helm and PyYAML installed. It lints and renders without a cluster, verifies both claim forms, checks supported inventory and retention combinations and their refusals, and runs the rendered init command against disposable store-file fixtures.

Before depending on a storage driver, exercise the release on a disposable Kubernetes cluster. Seed known CAS bytes and a valid action, restart on the same claim, verify the expected hit and bytes, and exercise bad quota and retention rollbacks. Check service unavailability during replacement, reprobe time, claim retention on uninstall and recovery after reattachment. Where using `ReadWriteOncePod`, verify the driver refuses a competing test pod for the claim. Record the image revision, driver, volume type, configured quotas and elapsed recovery. Offline rendering supplies evidence for manifest and config behavior. Driver behavior, real volume exhaustion and sustained workload operation require separate verification.
