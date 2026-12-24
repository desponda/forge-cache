"""Render the local Helm chart without a kubeconfig or cluster."""
from pathlib import Path
import subprocess

import yaml


chart = Path(__file__).resolve().parents[1] / "deploy/helm/forge-cache"


def render(*args):
    raw = subprocess.check_output(["helm", "template", "ci", str(chart), *args])
    docs = list(yaml.safe_load_all(raw))
    assert sorted(d["kind"] for d in docs) == ["Service", "StatefulSet"]
    service, workload = sorted(docs, key=lambda d: d["kind"])
    assert "ports" not in service["spec"]
    spec = workload["spec"]
    assert spec["replicas"] == 1
    assert service["spec"]["clusterIP"] == "None"
    assert service["metadata"]["name"] == spec["serviceName"]
    assert service["spec"]["selector"] == spec["selector"]["matchLabels"] == spec["template"]["metadata"]["labels"]
    pod = spec["template"]["spec"]
    assert not pod.get("hostNetwork")
    assert not pod["enableServiceLinks"]
    assert pod["securityContext"]["runAsNonRoot"]
    assert pod["securityContext"]["runAsUser"] == pod["securityContext"]["fsGroup"] == 1000
    assert pod["securityContext"]["seccompProfile"]["type"] == "RuntimeDefault"
    assert pod["automountServiceAccountToken"] is False
    assert pod["nodeSelector"]["kubernetes.io/os"] == "linux"
    container, = pod["containers"]
    assert container.get("command") == ["forge-service"]
    assert container.get("args") == ["/data", "9092"]
    probe = container["readinessProbe"]
    assert probe["exec"]["command"] == ["forge-service", "check"]
    assert 0 < probe["timeoutSeconds"] < probe["periodSeconds"]
    assert container["securityContext"]["capabilities"]["drop"] == ["ALL"]
    assert container["securityContext"]["readOnlyRootFilesystem"]
    assert not container.get("ports")
    assert container["securityContext"]["allowPrivilegeEscalation"] is False
    assert container["volumeMounts"] == [{"name": "data", "mountPath": "/data"}]
    env = {item["name"]: item["value"] for item in container["env"]}
    assert set(env) == {"FORGE_MAX_BYTES", "FORGE_MAX_PARTS", "FORGE_MAX_OBJECTS"}
    return spec, pod, container, env


subprocess.run(["helm", "lint", "--strict", str(chart)], check=True)
spec, pod, container, env = render()
assert container["image"] == "forge-cache:rust-dev"
assert container["imagePullPolicy"] == "Never"
assert env == {"FORGE_MAX_BYTES": "1073741824", "FORGE_MAX_OBJECTS": "65536", "FORGE_MAX_PARTS": "262144"}
claim, = spec["volumeClaimTemplates"]
assert claim["spec"]["accessModes"] == ["ReadWriteOnce"]
assert "storageClassName" not in claim["spec"]
assert claim["spec"]["resources"]["requests"]["storage"] == "8Gi"
spec, pod, container, env = render("--set", "cache.maxMiB=8192,cache.maxObjects=500000,cache.maxParts=2000000",
                                   "--set", "storage.className=local-nvme,storage.size=32Gi",
                                   "--set", "resources.requests.cpu=2,nodeSelector.disk=nvme")
assert env == {"FORGE_MAX_BYTES": "8589934592", "FORGE_MAX_OBJECTS": "500000", "FORGE_MAX_PARTS": "2000000"}
assert spec["volumeClaimTemplates"][0]["spec"]["storageClassName"] == "local-nvme"
assert pod["nodeSelector"]["disk"] == "nvme"
assert container["resources"]["requests"]["cpu"] == 2
spec, pod, _, _ = render("--set", "storage.existingClaim=private-cache")
assert "volumeClaimTemplates" not in spec
assert pod["volumes"][0]["persistentVolumeClaim"]["claimName"] == "private-cache"
invalid = [
    "hostNetwork=true", "grpc.bind=0.0.0.0", "replicaCount=2", "cache.maxMiB=-1", "cache.maxMiB=0.5",
    "cache.maxParts=9007199254740992", "cache.maxMib=10", "storage.size=0Gi",
    "storage.size=1024Mi", "cache.maxMiB=9000", "resources.requests.cup=2",
    r"nodeSelector.kubernetes\.io/os=windows", "service.type=LoadBalancer",
]
for setting in invalid:
    result = subprocess.run(["helm", "template", "ci", str(chart), "--set", setting], capture_output=True)
    assert result.returncode != 0, setting
dotted = subprocess.run(["helm", "template", "ci.build", str(chart)], capture_output=True)
assert dotted.returncode != 0
print("Chart checks passed")
