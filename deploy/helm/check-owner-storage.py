"""Compare saved Helm manifests before upgrading or rolling back one owner."""
import argparse
from pathlib import Path

import yaml


def owner_storage(path):
    with path.open(encoding="utf-8") as stream:
        workloads = [
            doc for doc in yaml.safe_load_all(stream)
            if doc and doc.get("kind") == "StatefulSet"
        ]
    if len(workloads) != 1:
        raise ValueError(f"{path} must contain exactly one StatefulSet")

    owner = workloads[0]
    metadata = owner["metadata"]
    if metadata.get("labels", {}).get("app.kubernetes.io/name") != "forge-cache":
        raise ValueError(f"{path} does not describe a Forge Cache StatefulSet")
    spec = owner["spec"]
    if spec.get("ordinals", {}).get("start", 0) != 0 or spec.get("replicas", 1) not in (0, 1):
        raise ValueError(f"{path} must select a single owner at ordinal zero or suspend it")
    pod = spec["template"]["spec"]
    containers = [container for container in pod["containers"] if container["name"] == "cache"]
    if len(containers) != 1:
        raise ValueError(f"{path} must contain exactly one cache container")
    cache, = containers
    mounts = [mount for mount in cache["volumeMounts"] if mount["mountPath"] == "/data"]
    if mounts != [{"name": "data", "mountPath": "/data"}]:
        raise ValueError(f"{path} must mount the writable data volume directly at /data")

    templates = spec.get("volumeClaimTemplates", [])
    volumes = [volume for volume in pod.get("volumes", []) if volume["name"] == "data"]
    if templates:
        retention = spec.get("persistentVolumeClaimRetentionPolicy", {})
        if volumes or len(templates) != 1 or templates[0]["metadata"]["name"] != "data":
            raise ValueError(f"{path} must select only the generated data claim")
        if any(retention.get(event, "Retain") != "Retain" for event in ("whenDeleted", "whenScaled")):
            raise ValueError(f"{path} must retain the generated claim on deletion and scale-down")
        selection = ("generated", templates[0])
    else:
        if len(volumes) != 1:
            raise ValueError(f"{path} must select exactly one existing data volume")
        volume, = volumes
        claim = volume.get("persistentVolumeClaim", {})
        if not claim.get("claimName") or claim.get("readOnly", False):
            raise ValueError(f"{path} must select a writable existing claim")
        selection = ("existing", claim["claimName"])

    return metadata["name"], metadata.get("namespace"), selection


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("current", type=Path, help="Helm manifest for the applied revision")
    parser.add_argument("target", type=Path, help="Rendered candidate or saved rollback manifest")
    args = parser.parse_args()
    try:
        current_name, current_namespace, current_storage = owner_storage(args.current)
        target_name, target_namespace, target_storage = owner_storage(args.target)
        if current_name != target_name or (
            current_namespace and target_namespace and current_namespace != target_namespace
        ):
            raise ValueError("compare manifests for the same StatefulSet and namespace")
        if current_storage != target_storage:
            raise ValueError("storage selection changed. Keep the claim name and template for an in-place rollout.")
    except (OSError, ValueError, KeyError, TypeError, AttributeError, yaml.YAMLError) as error:
        parser.exit(1, f"Storage preflight failed: {error}\n")
    print(f"Storage selection is unchanged for {current_name}")


if __name__ == "__main__":
    main()
