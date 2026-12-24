"""Render the local Helm chart without a kubeconfig or cluster."""
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import yaml


chart = Path(__file__).resolve().parents[1] / "deploy/helm/forge-cache"


def render(*args):
    raw = subprocess.check_output(["helm", "template", "ci", str(chart), *args])
    docs = list(yaml.safe_load_all(raw))
    assert sorted(d["kind"] for d in docs) == ["Service", "StatefulSet"]
    service, workload = sorted(docs, key=lambda d: d["kind"])
    assert "ports" not in service["spec"]
    assert service["spec"].get("type", "ClusterIP") == "ClusterIP"
    spec = workload["spec"]
    assert spec["replicas"] == 1
    assert service["spec"]["clusterIP"] == "None"
    assert service["metadata"]["name"] == spec["serviceName"]
    assert service["spec"]["selector"] == spec["selector"]["matchLabels"] == spec["template"]["metadata"]["labels"]
    pod = spec["template"]["spec"]
    assert not pod.get("hostNetwork")
    assert not pod.get("hostPID")
    assert not pod.get("hostIPC")
    assert not pod["enableServiceLinks"]
    assert pod["securityContext"]["runAsNonRoot"]
    assert pod["securityContext"]["runAsUser"] == pod["securityContext"]["fsGroup"] == 1000
    assert pod["securityContext"]["seccompProfile"]["type"] == "RuntimeDefault"
    assert pod["automountServiceAccountToken"] is False
    assert pod["nodeSelector"]["kubernetes.io/os"] == "linux"
    container, = pod["containers"]
    assert container.get("command") == ["forge-service"]
    assert container.get("args") == ["/data", "9092"]
    assert container["readinessProbe"] == {
        "exec": {"command": ["forge-service", "check"]},
        "timeoutSeconds": 5, "periodSeconds": 15,
    }
    assert container["securityContext"]["capabilities"]["drop"] == ["ALL"]
    assert container["securityContext"]["readOnlyRootFilesystem"]
    assert "ports" not in container
    assert "livenessProbe" not in container
    assert container["securityContext"]["allowPrivilegeEscalation"] is False
    assert container["volumeMounts"] == [{"name": "data", "mountPath": "/data"}]
    env = {item["name"]: item["value"] for item in container["env"]}
    assert len(env) == len(container["env"])
    assert all(isinstance(value, str) for value in env.values())
    return spec, pod, container, env


subprocess.run(["helm", "lint", "--strict", str(chart), "--kube-version", "1.27.0"], check=True)
spec, pod, container, env = render("--kube-version", "1.27.0")
assert container["image"] == "forge-cache:rust-dev"
assert container["imagePullPolicy"] == "Never"
assert container["terminationMessagePolicy"] == "FallbackToLogsOnError"
assert "startupProbe" not in container
assert "initContainers" not in pod
assert spec["persistentVolumeClaimRetentionPolicy"] == {"whenDeleted": "Retain", "whenScaled": "Retain"}
assert env == {"FORGE_MAX_BYTES": "1073741824", "FORGE_MAX_OBJECTS": "65536", "FORGE_MAX_PARTS": "262144"}
claim, = spec["volumeClaimTemplates"]
assert claim["spec"]["accessModes"] == ["ReadWriteOnce"]
assert "storageClassName" not in claim["spec"]
assert claim["spec"]["resources"]["requests"]["storage"] == "8Gi"
spec, pod, container, env = render(
    "--set", "cache.maxMiB=8192,cache.maxObjects=500000,cache.maxParts=2000000",
    "--set", "storage.className=local-nvme,storage.size=32Gi",
    "--set", "resources.requests.cpu=2,nodeSelector.disk=nvme",
    "--set", "tolerations[0].key=disk,tolerations[0].operator=Exists,tolerations[0].effect=NoSchedule",
)
assert env == {"FORGE_MAX_BYTES": "8589934592", "FORGE_MAX_OBJECTS": "500000", "FORGE_MAX_PARTS": "2000000"}
assert spec["volumeClaimTemplates"][0]["spec"]["storageClassName"] == "local-nvme"
assert pod["nodeSelector"]["disk"] == "nvme"
assert pod["tolerations"] == [{"key": "disk", "operator": "Exists", "effect": "NoSchedule"}]
assert container["resources"]["requests"]["cpu"] == 2
spec, pod, _, _ = render("--set", "storage.existingClaim=private-cache")
assert "volumeClaimTemplates" not in spec
assert pod["volumes"][0]["persistentVolumeClaim"]["claimName"] == "private-cache"

# Inventory alone scans occupancy without enabling reference tracking or eviction.
_, _, _, env = render("--set", "inventory.enabled=true,inventory.port=9094,cache.maxParts=262145")
assert env == {
    "FORGE_MAX_BYTES": "1073741824", "FORGE_MAX_OBJECTS": "65536",
    "FORGE_MAX_PARTS": "262145", "FORGE_INVENTORY_PORT": "9094",
}
_, _, _, env = render("--set", "inventory.enabled=true,inventory.trackOwners=true")
assert env["FORGE_TRACK_OWNERS"] == "1"
assert env["FORGE_INVENTORY_PORT"] == "9093"
assert "FORGE_RETENTION" not in env
_, _, _, env = render("--set", "cache.retention=fifo")
assert env["FORGE_RETENTION"] == "fifo"
assert "FORGE_INVENTORY_PORT" not in env
_, _, _, env = render("--set", "cache.retention=second-chance,inventory.enabled=true")
assert env["FORGE_RETENTION"] == "second-chance"
assert env["FORGE_INVENTORY_PORT"] == "9093"
assert "FORGE_TRACK_OWNERS" not in env

spec, pod, container, _ = render(
    "--kube-version", "1.29.3-gke.100", "--is-upgrade",
    "--set", "storage.accessMode=ReadWriteOncePod,storage.requireExistingStore=true,"
             "storage.size=2Gi,storage.reserveMiB=1024,probes.startupFailureThreshold=30",
    "--set", "image.ref=forge-cache:verified,image.pullPolicy=IfNotPresent,image.pullSecrets[0]=registry",
)
assert spec["volumeClaimTemplates"][0]["spec"]["accessModes"] == ["ReadWriteOncePod"]
assert pod["imagePullSecrets"] == [{"name": "registry"}]
assert container["startupProbe"] == {
    "exec": {"command": ["forge-service", "check"]},
    "timeoutSeconds": 5, "periodSeconds": 5, "failureThreshold": 30,
}
guard, = pod["initContainers"]
assert guard["name"] == "require-existing-store"
assert guard["image"] == container["image"] == "forge-cache:verified"
assert guard["imagePullPolicy"] == container["imagePullPolicy"] == "IfNotPresent"
assert guard["securityContext"] == container["securityContext"]
assert guard["resources"] == container["resources"]
assert guard["terminationMessagePolicy"] == "FallbackToLogsOnError"
assert guard["volumeMounts"] == [{"name": "data", "mountPath": "/data", "readOnly": True}]
assert guard["args"][-1] == "/data"

# Exercise the actual rendered init command against disposable filesystem fixtures.
with TemporaryDirectory() as directory:
    for state, missing in [
        ("empty", "payload.v1.seg"),
        ("partial", "index.v1.redb"),
        ("directory", "index.v1.redb"),
        ("symlink", "index.v1.redb"),
        ("complete", None),
    ]:
        store = Path(directory) / state
        store.mkdir()
        payload = store / "payload.v1.seg"
        index = store / "index.v1.redb"
        if state != "empty":
            payload.write_bytes(b"")
        if state == "directory":
            index.mkdir()
        if state == "symlink":
            index.symlink_to(payload)
        if state == "complete":
            index.write_bytes(b"fixture")
        command = guard["command"] + guard["args"][:-1] + [str(store)]
        outcome = subprocess.run(command, capture_output=True, text=True, timeout=5)
        assert (outcome.returncode == 0) == (missing is None), (state, outcome.stderr)
        if missing:
            assert missing in outcome.stderr, (state, outcome.stderr)
        else:
            assert payload.read_bytes() == b"" and index.read_bytes() == b"fixture"

spec, pod, _, _ = render("--set", "storage.existingClaim=private-cache,storage.requireExistingStore=true")
assert "volumeClaimTemplates" not in spec
assert "persistentVolumeClaimRetentionPolicy" not in spec
assert pod["initContainers"][0]["volumeMounts"] == guard["volumeMounts"]
invalid = [
    "hostNetwork=true", "grpc.bind=0.0.0.0", "replicaCount=2", "cache.maxMiB=-1", "cache.maxMiB=0.5",
    "cache.maxParts=9007199254740992", "cache.maxMib=10", "storage.size=0Gi",
    "resources.requests.cup=2",
    r"nodeSelector.kubernetes\.io/os=windows", "service.type=LoadBalancer",
    "cache.retention=true", "cache.retention=FIFO", "inventory.enabled=1",
    "inventory.port=9092", "inventory.port=1023", "inventory.port=65536",
    "inventory.metrics.enabled=true",
    "storage.requireExistingStore=1", "storage.existingClaim=Invalid_Claim",
    "storage.accessMode=ReadWriteMany",
    "storage.reserveMiB=0",
    "probes.startupFailureThreshold=-1", "probes.startupFailureThreshold=721",
    "probes.liveness=true",
    "tolerations[0].operator=In", "tolerations[0].effects=NoSchedule",
]
for setting in invalid:
    result = subprocess.run(
        ["helm", "template", "ci", str(chart), "--set", setting], capture_output=True, text=True,
    )
    assert result.returncode != 0 and "values" in result.stderr, (setting, result.stderr)

refusals = [
    ("inventory.trackOwners=true", "requires inventory.enabled"),
    ("inventory.enabled=true,inventory.trackOwners=true,cache.retention=fifo", "requires cache.retention=off"),
    ("inventory.enabled=true,inventory.trackOwners=true,cache.maxParts=262145", "at most 262144"),
    ("cache.retention=second-chance,cache.maxParts=262145", "at most 262144"),
    ("storage.size=1024Mi", "cache.maxMiB plus storage.reserveMiB"),
    ("cache.maxMiB=9000", "cache.maxMiB plus storage.reserveMiB"),
    ("storage.size=2Gi,storage.reserveMiB=1025", "cache.maxMiB plus storage.reserveMiB"),
    ("storage.size=9999999999Ti", "maximum representable capacity"),
    ("storage.existingClaim=private-cache,storage.reserveMiB=1024", "only be changed for generated claims"),
    ("storage.existingClaim=private-cache,storage.accessMode=ReadWriteOncePod", "only be changed for generated claims"),
    ("tolerations[0].operator=Exists,tolerations[0].value=nvme", "an empty value for Exists"),
    ("tolerations[0].key=disk,tolerations[0].tolerationSeconds=0", "requires the NoExecute effect"),
]
for setting, message in refusals:
    result = subprocess.run(
        ["helm", "template", "ci", str(chart), "--kube-version", "1.29.0", "--set", setting],
        capture_output=True, text=True,
    )
    assert result.returncode != 0 and message in result.stderr, (setting, result.stderr)
rwop_early = subprocess.run(["helm", "template", "ci", str(chart), "--kube-version", "1.28.9",
                             "--set", "storage.accessMode=ReadWriteOncePod"], capture_output=True, text=True)
assert rwop_early.returncode != 0 and "requires Kubernetes 1.29" in rwop_early.stderr
dotted = subprocess.run(["helm", "template", "ci.build", str(chart)], capture_output=True)
assert dotted.returncode != 0
print("Chart checks passed")
