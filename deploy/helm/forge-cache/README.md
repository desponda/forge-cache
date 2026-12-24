# Forge Cache on Kubernetes

Run the Node reference server for one trusted build environment. One Linux pod owns a SQLite database. Both listeners stay on loopback. Other containers in the same pod share that access. The headless Service supplies StatefulSet identity only. A user with port-forward permission can read artifacts and overwrite action results through the tunnel. Restrict that permission and use a separate release and volume for each trust boundary.

## Local quick start

Use Helm 3, Kubernetes 1.27 or later, a default StorageClass with POSIX locking and a Linux node. These examples assume an existing local kind cluster and the current namespace. Choose a release name without dots. From the repository root run

    docker build -f deploy/Dockerfile -t forge-cache:dev .
    kind load docker-image forge-cache:dev
    helm upgrade --install build deploy/helm/forge-cache --wait --timeout 5m
    kubectl port-forward --address 127.0.0.1 pod/forge-build-0 9091:9091 9092:9092

Keep the tunnel open. Open http://127.0.0.1:9091/ for inventory or run the following in a Bazel workspace.

    bazel build --remote_cache=grpc://127.0.0.1:9092 //...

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

Apply a full set of overrides with `helm upgrade --install build deploy/helm/forge-cache -f build.yaml --wait`. This example illustrates configuration. Size the pod from measured demand.

| Setting | Default | Operational effect |
| --- | --- | --- |
| cache.maxMiB | 1024 | Unique live chunk payload budget in MiB. Allow extra space for indexes, WAL, free pages and temporary files. |
| cache.maxObjects and cache.maxParts | 65536 and 262144 | Limits for objects and ordered references. Increase for many small artifacts or large manifests. |
| storage.size and storage.className | 8Gi and cluster default | Use local NVMe or a block volume supporting SQLite WAL, file locking and sync. Avoid shared network filesystems. |
| storage.existingClaim | unset | Mount a dedicated writable claim instead of creating one. Check free space and UID/GID 1000 access yourself. |
| resources | 250m CPU and 512Mi requested, 2Gi memory limit | No default CPU limit. Buffered transfers and inventory scans can exhaust memory. Monitor peak RSS and OOM events. |
| nodeSelector and tolerations | Linux nodes | Match the volume topology. Local NVMe can pin the cache to one node. |

## Lifecycle

- The readiness probe connects to both listeners every 15 seconds. It cannot certify stored data. A slow startup or a busy SQLite writer should not trigger a liveness restart.
- Changing pod settings restarts the single writer. Expect downtime and reconnect the tunnel. Reducing budgets below existing usage prevents startup. Restore the previous values if that happens.
- Treat the claim template as immutable. For expansion follow your CSI driver's PVC procedure. For a new storage class or a switch to an existing claim use a new release and independent volume. Never scale the StatefulSet or mount its database in a second writer.
- StatefulSet claims are retained by default on uninstall. For release build the generated PVC is data-forge-build-0. Reusing the name can reopen prior data. Check ownership and capacity before reuse. A supplied claim stays outside Helm ownership.
- Inspect startup with `kubectl describe pod forge-build-0`, `kubectl logs forge-build-0` and `kubectl get pvc`. No TLS, client authentication, replication or automatic failover is provided.

## Offline checks

Run `python3 scripts/check-chart.py` from the repository root with Helm and PyYAML installed. The checks lint and render the chart, exercise alternate storage and scheduling, and reject unsafe or misspelled values. Test the actual storage driver, restart and port forwarding on a disposable cluster before relying on this setup.
