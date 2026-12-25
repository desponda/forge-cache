# Forge Cache on Kubernetes

Run one pre-production Rust service for a trusted build environment. A single Linux pod owns the segment and redb index. The gRPC listener binds to 127.0.0.1 on port 9092. Other containers in the same pod share that access. The headless Service supplies StatefulSet identity only. A user with port-forward permission can read artifacts and overwrite action results through the tunnel. Restrict that permission and use a separate release and volume for each trust boundary.

The [split deployment design](../../../docs/decisions/0006-frontend-storage.md) is planned. The chart does not route traffic between pods. Increasing the replica count or sharing a claim would violate storage ownership. Use the [operator runbook](../../../docs/OPERATIONS.md) for retention, inventory, volume reuse and rollout recovery.

## Moving from chart 0.1

Install chart 0.2 under a new release name with a new dedicated volume. Check for a retained PVC before installation. Keep the old Node release and its data separate. The native service uses `payload.v1.seg` and `index.v1.redb` directly under `/data` and refuses a directory containing `forge.db`. This check cannot identify every legacy or incomplete store. There is no in-place data migration. Rebuild to warm the new cache. For rollback, reconnect to the old release with its original volume.

## Local quick start

Use Helm 3, Kubernetes 1.27 or later, a default StorageClass with POSIX locking and a Linux node. These examples assume an existing local kind cluster and the current namespace. Choose a release name without dots. From the repository root run

    docker build -f deploy/Dockerfile -t forge-cache:rust-dev .
    bash scripts/check-image.sh
    kind load docker-image forge-cache:rust-dev
    helm install build deploy/helm/forge-cache --wait --timeout 5m
    kubectl port-forward --address 127.0.0.1 pod/forge-build-0 9092:9092

Keep the tunnel open and run the following in a Bazel workspace. This image serves REAPI only. The earlier HTTP dashboard is unavailable.

    bazel build --remote_cache=grpc://127.0.0.1:9092 //...

Use the [local image smoke check](../../../docs/IMAGE_SMOKE.md) to exercise
restart, named-volume persistence, and shutdown on a local Docker daemon.

The default pull policy is Never. Preload the image on every eligible node. For a registry use an image you control, set image.ref to its full digest reference and set image.pullPolicy to IfNotPresent. Supply image.pullSecrets as a list of existing secret names if needed. Change the digest to roll out a new build. The chart does not publish images.

## Tuning

Start with [values.yaml](values.yaml). For example, save these overrides as build.yaml before installing on nodes with the matching label and StorageClass.

    storage:
      className: local-nvme
      size: 64Gi
    cache:
      maxMiB: 16384
      maxObjects: 250000
      maxParts: 1000000
    resources:
      requests:
        cpu: "1"
        memory: 2Gi
      limits:
        memory: 4Gi
    nodeSelector:
      disk: nvme

Apply a full set of overrides with `helm install build-rust deploy/helm/forge-cache -f build.yaml --wait`. This example illustrates configuration. Size the pod from measured demand.

| Setting | Default | Operational effect |
| --- | --- | --- |
| cache.maxMiB | 1024 | Segment length, including unpublished tails, plus live action bytes in MiB. Leave room for redb overhead and temporary files. |
| cache.maxObjects and cache.maxParts | 65536 and 262144 | Limits for CAS objects and ordered references. Each action also consumes one slot in both limits. |
| cache.retention | off | Experimental FIFO or second-chance replacement of unpinned CAS objects. See the operator runbook for admission limits. |
| storage.size and storage.className | 8Gi and cluster default | Use local NVMe or a block volume supporting file locking and durable sync. Avoid shared network filesystems. |
| storage.reserveMiB | 1 | Minimum difference between the generated claim request and the cache byte quota. Set a reserve based on measured overhead. |
| storage.minFreeMiB | 0 | Runtime free-space threshold for new writes, in whole MiB. Zero disables sampling and omits `FORGE_MIN_FREE_BYTES`. Use an owner image that supports the setting. |
| storage.accessMode | ReadWriteOnce | Choose ReadWriteOncePod for a fresh generated claim on a compatible CSI driver and Kubernetes 1.29 or later. |
| storage.existingClaim | unset | Mount a dedicated writable claim instead of creating one. Check free space and UID/GID 1000 access yourself. |
| storage.requireExistingStore | false | Run the read-only init file check and set `FORGE_REQUIRE_EXISTING_STORE=1` for every owner start. Use an image that supports strict reopen and supplies `/bin/sh`. |
| inventory.enabled and inventory.port | false and 9093 | Optional loopback dashboard, inventory API and metrics. |
| inventory.trackOwners | false | Enable live ownership inspection when retention is off. Retention already tracks owners. |
| probes.startupFailureThreshold | 0 | Optionally allow a bounded startup window using the same loopback check as readiness. |
| lifecycle.maintenance | false | Request zero replicas without changing the claim. Wait for the old pod to terminate before using the volume. |
| lifecycle.terminationGracePeriodSeconds | 45 | Kubernetes termination grace. Accepts 35–300 seconds to accommodate the supported owner's 30-second SIGTERM drain. |
| resources | 250m CPU and 512Mi requested, 2Gi memory limit | No default CPU limit. Concurrent buffered transfers can exhaust memory. Monitor peak RSS and OOM events. |
| nodeSelector and tolerations | Linux nodes | Match the volume topology. Local NVMe can pin the cache to one node. |

## Lifecycle

- With `storage.requireExistingStore=true`, the owner opens an existing segment and index without initializing missing files. A standard owner requires a persisted member ID. Verify the bound volume and known data before resuming clients. See the [volume recovery guide](../../../docs/VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store).
- `storage.minFreeMiB` checks available filesystem space before admitting a new write. The owner requires the threshold plus the input bytes charged to the segment or index. A low-space refusal returns `RESOURCE_EXHAUSTED` without triggering retention eviction. Reads remain available. The setting reserves no blocks. The chart checks the threshold against a generated claim request. For a supplied claim, verify capacity and writable headroom with the [offline sizing check](../../../docs/SIZING.md#byte-quota-and-pvc-overhead).
- Every 15 seconds the readiness probe runs `forge-service check` inside the pod. It gives a loopback REAPI FindMissingBlobs call two seconds to complete, including connection setup. Both a hit and a miss pass. Persistent storage-worker saturation can make the pod unready. The probe reads the index without reading payload or recording recency. It cannot certify payload integrity, available capacity or durable writes. No liveness restart is configured.
- If an index commit returns an error, the server exits with code 1. Check pod logs for `uncertain index commit`. Clients may lose in-flight calls. Investigate persistent storage errors before relying on a restarted pod.
- The service accepts blobs up to 16 MiB and action results up to 1 MiB. Writes can fail at capacity. Monitor disk space and cache errors. Automatic eviction requires explicit retention opt-in.
- Changing pod settings restarts the single writer. Expect downtime and reconnect the tunnel. Reducing budgets below existing usage prevents startup. Restore the previous values if that happens.
- Treat the claim template as immutable. For expansion follow your CSI driver's PVC procedure. For a new storage class or a switch to an existing claim use a new release and independent volume. Never scale the StatefulSet or mount its database in a second writer.
- Generated StatefulSet claims are configured to retain on deletion and scale-down. For release build the generated PVC is data-forge-build-0. Reusing the name can reopen prior data. Check ownership and capacity before reuse. A supplied claim stays outside Helm ownership.
- Inspect startup with `kubectl describe pod forge-build-0`, `kubectl logs forge-build-0` and `kubectl get pvc`. No TLS, client authentication, replication or automatic failover is provided.

## Offline checks

Run from the repository root with Helm 3 on `PATH` and a Unix shell. Fetch
the locked Rust dependencies once before running the checks offline.

```sh
cargo fetch --locked --manifest-path native/Cargo.toml
cargo test --locked --offline --manifest-path native/Cargo.toml --no-default-features \
  --example helm-check
cargo run --locked --offline --manifest-path native/Cargo.toml --no-default-features \
  --example helm-check -- chart
```

The checks lint and render the chart, exercise alternate storage and
scheduling, and reject unsafe or misspelled values. Test the actual storage
driver, restart and port forwarding on a disposable cluster before relying
on this setup.
