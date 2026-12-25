"""Render the local Helm chart without a kubeconfig or cluster."""
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import yaml


chart = Path(__file__).resolve().parents[1] / "deploy/helm/forge-cache"


def manifest(*args):
    return subprocess.check_output(["helm", "template", "ci", str(chart), *args])


def render(*args, replicas=1):
    raw = manifest(*args)
    docs = list(yaml.safe_load_all(raw))
    assert sorted(d["kind"] for d in docs) == ["Service", "StatefulSet"]
    service, workload = sorted(docs, key=lambda d: d["kind"])
    assert "ports" not in service["spec"]
    assert service["spec"].get("type", "ClusterIP") == "ClusterIP"
    spec = workload["spec"]
    assert spec["replicas"] == replicas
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
    assert container["command"] == ["forge-service"]
    assert container["args"] == ["/data", "9092"]
    assert "preStop" not in container.get("lifecycle", {})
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
assert pod["terminationGracePeriodSeconds"] == 45
assert "startupProbe" not in container
assert "initContainers" not in pod
assert spec["persistentVolumeClaimRetentionPolicy"] == {"whenDeleted": "Retain", "whenScaled": "Retain"}
assert env == {"FORGE_MAX_BYTES": "1073741824", "FORGE_MAX_OBJECTS": "65536", "FORGE_MAX_PARTS": "262144"}
claim, = spec["volumeClaimTemplates"]
assert claim["spec"]["accessModes"] == ["ReadWriteOnce"]
assert "storageClassName" not in claim["spec"]
assert claim["spec"]["resources"]["requests"]["storage"] == "8Gi"
active_spec = spec
maintenance_spec, maintenance_pod, _, _ = render("--set", "lifecycle.maintenance=true", replicas=0)
assert maintenance_spec == {**active_spec, "replicas": 0}
assert maintenance_pod["terminationGracePeriodSeconds"] == 45
_, pod, _, _ = render("--set", "lifecycle.terminationGracePeriodSeconds=35")
assert pod["terminationGracePeriodSeconds"] == 35
_, pod, _, _ = render("--set", "lifecycle.terminationGracePeriodSeconds=75")
assert pod["terminationGracePeriodSeconds"] == 75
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
maintained_claim, _, _, _ = render(
    "--set", "storage.existingClaim=private-cache,lifecycle.maintenance=true", replicas=0,
)
assert maintained_claim == {**spec, "replicas": 0}

# The runtime brake can intentionally stop writes before the logical quota.
_, _, _, env = render("--set", "storage.minFreeMiB=7680,cache.retention=fifo")
assert env["FORGE_MAX_BYTES"] == "1073741824"
assert env["FORGE_MIN_FREE_BYTES"] == "8053063680"
assert env["FORGE_RETENTION"] == "fifo"
spec, _, _, env = render(
    "--set", "storage.existingClaim=private-cache,storage.size=1024Mi,storage.minFreeMiB=2048",
)
assert "volumeClaimTemplates" not in spec
assert env["FORGE_MIN_FREE_BYTES"] == "2147483648"
_, _, _, env = render("--set", "storage.existingClaim=private-cache,storage.minFreeMiB=8796093022207")
assert env["FORGE_MIN_FREE_BYTES"] == "9223372036853727232"
_, _, _, env = render("--set", "storage.minFreeMiB=0")
assert "FORGE_MIN_FREE_BYTES" not in env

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

spec, pod, container, env = render(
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
assert env["FORGE_REQUIRE_EXISTING_STORE"] == "1"
guard, = pod["initContainers"]
assert "FORGE_REQUIRE_EXISTING_STORE" not in {item["name"] for item in guard.get("env", [])}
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
        ("empty-index", "index.v1.redb"),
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
        if state == "empty-index":
            index.touch()
        if state == "complete":
            index.write_bytes(b"fixture")
        command = guard["command"] + guard["args"][:-1] + [str(store)]
        outcome = subprocess.run(command, capture_output=True, text=True, timeout=5)
        assert (outcome.returncode == 0) == (missing is None), (state, outcome.stderr)
        if missing:
            assert missing in outcome.stderr, (state, outcome.stderr)
        else:
            assert payload.read_bytes() == b"" and index.read_bytes() == b"fixture"

spec, pod, _, env = render("--set", "storage.existingClaim=private-cache,storage.requireExistingStore=true")
assert "volumeClaimTemplates" not in spec
assert "persistentVolumeClaimRetentionPolicy" not in spec
assert pod["initContainers"][0]["volumeMounts"] == guard["volumeMounts"]
assert env["FORGE_REQUIRE_EXISTING_STORE"] == "1"
_, maintenance_pod, _, maintenance_env = render(
    "--set", "storage.requireExistingStore=true,lifecycle.maintenance=true", replicas=0,
)
assert maintenance_pod["initContainers"][0]["name"] == "require-existing-store"
assert maintenance_env["FORGE_REQUIRE_EXISTING_STORE"] == "1"
_, pod, _, env = render("--set", "storage.existingClaim=private-cache,storage.requireExistingStore=false")
assert "initContainers" not in pod
assert "FORGE_REQUIRE_EXISTING_STORE" not in env

# Run the operator preflight on real Helm output. A saved rollback manifest
# travels through the same comparison as an upgrade preview.
with TemporaryDirectory() as directory:
    preflight = chart.parent / "check-owner-storage.py"
    inputs = {}
    for name, settings in [
        ("serving", None),
        ("maintenance", "lifecycle.maintenance=true,storage.requireExistingStore=true"),
        ("resumed", "storage.requireExistingStore=true,image.ref=forge-cache:candidate"),
        ("generated-size", "storage.size=16Gi"),
        ("generated-class", "storage.className=another-class"),
        ("generated-mode", "storage.accessMode=ReadWriteOncePod"),
        ("supplied", "storage.existingClaim=private-cache"),
        ("supplied-maintenance", "storage.existingClaim=private-cache,lifecycle.maintenance=true"),
        ("supplied-different", "storage.existingClaim=other-cache"),
    ]:
        options = ["--kube-version", "1.29.0", "--is-upgrade"]
        if settings:
            options.extend(["--set", settings])
        current = Path(directory) / f"{name}.yaml"
        current.write_bytes(manifest(*options))
        inputs[name] = current

    unsafe = list(yaml.safe_load_all(inputs["serving"].read_bytes()))
    owner = next(doc for doc in unsafe if doc["kind"] == "StatefulSet")
    for name, field, value in (("ordinal", "ordinals", {"start": 1}), ("multiple", "replicas", 2)):
        original = owner["spec"].get(field)
        owner["spec"][field] = value
        inputs[name] = Path(directory) / f"{name}.yaml"
        inputs[name].write_text(yaml.safe_dump_all(unsafe))
        if original is None:
            del owner["spec"][field]
        else:
            owner["spec"][field] = original
    owner["spec"]["persistentVolumeClaimRetentionPolicy"]["whenScaled"] = "Delete"
    inputs["deleting"] = Path(directory) / "deleting.yaml"
    inputs["deleting"].write_text(yaml.safe_dump_all(unsafe))
    del owner["spec"]["persistentVolumeClaimRetentionPolicy"]
    inputs["legacy"] = Path(directory) / "legacy.yaml"
    inputs["legacy"].write_text(yaml.safe_dump_all(unsafe))
    owner["metadata"]["name"] = "forge-other"
    inputs["different-owner"] = Path(directory) / "different-owner.yaml"
    inputs["different-owner"].write_text(yaml.safe_dump_all(unsafe))
    owner["metadata"]["name"] = "forge-ci"
    cache, = owner["spec"]["template"]["spec"]["containers"]
    cache["volumeMounts"][0]["subPath"] = "other-store"
    inputs["subpath"] = Path(directory) / "subpath.yaml"
    inputs["subpath"].write_text(yaml.safe_dump_all(unsafe))

    for current, target, failure in [
        ("serving", "maintenance", None),
        ("maintenance", "resumed", None),
        ("resumed", "serving", None),
        ("resumed", "legacy", None),
        ("supplied", "supplied-maintenance", None),
        ("serving", "generated-size", "storage selection changed"),
        ("serving", "generated-class", "storage selection changed"),
        ("serving", "generated-mode", "storage selection changed"),
        ("serving", "supplied", "storage selection changed"),
        ("supplied", "serving", "storage selection changed"),
        ("supplied", "supplied-different", "storage selection changed"),
        ("serving", "ordinal", "single owner at ordinal zero"),
        ("serving", "multiple", "single owner at ordinal zero"),
        ("serving", "deleting", "must retain the generated claim"),
        ("serving", "different-owner", "same StatefulSet and namespace"),
        ("serving", "subpath", "data volume directly at /data"),
    ]:
        outcome = subprocess.run(
            [sys.executable, str(preflight), str(inputs[current]), str(inputs[target])],
            capture_output=True, text=True, timeout=5,
        )
        if failure:
            assert outcome.returncode == 1 and failure in outcome.stderr, (target, outcome.stderr)
        else:
            assert outcome.returncode == 0 and "unchanged" in outcome.stdout, (target, outcome.stderr)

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
    "storage.minFreeMiB=-1", "storage.minFreeMiB=0.5", "storage.minFreeMiB=1Mi",
    "storage.minFreeMiB=8796093022208",
    "probes.startupFailureThreshold=-1", "probes.startupFailureThreshold=721",
    "probes.liveness=true",
    "lifecycle.maintenance=1", "lifecycle.terminationGracePeriodSeconds=34",
    "lifecycle.terminationGracePeriodSeconds=301", "lifecycle.terminationGracePeriodSeconds=35.5",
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
    ("storage.minFreeMiB=8192", "storage.minFreeMiB must be smaller than storage.size"),
    ("storage.minFreeMiB=8193", "storage.minFreeMiB must be smaller than storage.size"),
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
