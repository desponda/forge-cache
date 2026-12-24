"""Check a rendered Forge owner manifest and report sizing estimates offline."""
import argparse
from fractions import Fraction
import json
import re
import sys

import yaml


MIB = 1 << 20
MAX_QUANTITY = (1 << 63) - 1
QUANTITY = re.compile(r"(\+?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+))([eE][+-]?[0-9]{1,3}|[a-zA-Z]*)")
DECIMAL = {"n": -9, "u": -6, "m": -3, "": 0, "k": 3, "M": 6, "G": 9, "T": 12, "P": 15, "E": 18}
BINARY = {unit + "i": 1 << (10 * power) for power, unit in enumerate("KMGTPE", start=1)}

# Single-owner runtime profile from main.rs, incoming.rs and store.rs.
OBJECT_BYTES = 16 * MIB
BATCH_BYTES = 3 * MIB
UNARY_CAS_DECODE_BYTES = 4 * MIB
CONNECTION_WINDOW_BYTES = MIB
SERVICE_LIMITS = {
    "active_bytestream_transfers": 4, "queued_bytestream_transfers": 16,
    "admitted_unary_calls": 8, "admitted_bytestream_reads": 8,
    "storage_calls": 8, "grpc_connections": 16, "grpc_streams_per_connection": 8,
    "tokio_worker_threads": 2, "batch_items": 4096,
    "object_bytes": str(OBJECT_BYTES), "batch_bytes": str(BATCH_BYTES), "action_result_bytes": str(MIB),
    "grpc_connection_receive_window_bytes": str(CONNECTION_WINDOW_BYTES),
    "grpc_stream_receive_window_bytes": str(128 << 10),
}

# Audit and dependency tracking caps in native/service/src/store.
OWNERSHIP_PARTS = 262144
ACTION_OUTPUTS = 4098
OUTPUT_FANOUT = 4096
DEPENDENCY_EDGES = 262144


def quantity(value):
    """Parse a nonnegative quantity exactly before comparing requests and limits."""
    match = QUANTITY.fullmatch(value) if isinstance(value, str) and len(value) <= 128 else None
    if not match:
        raise ValueError(f"invalid quantity {value!r}")
    number, suffix = match.groups()
    if suffix in BINARY:
        multiplier = BINARY[suffix]
    else:
        if suffix in DECIMAL:
            exponent = DECIMAL[suffix]
        elif re.fullmatch(r"[eE][+-]?[0-9]{1,3}", suffix):
            exponent = int(suffix[1:])
        else:
            raise ValueError(f"invalid quantity suffix {suffix!r}")
        multiplier = Fraction(10) ** exponent
    parsed = Fraction(number) * multiplier
    if parsed > MAX_QUANTITY:
        raise ValueError(f"quantity {value!r} exceeds signed 64-bit range")
    return parsed


def rounded_amount(value, scale=1):
    if value is None:
        return None
    scaled = value * scale
    return str(-(-scaled.numerator // scaled.denominator))


def number_in_env(env, name, *, default=None):
    value = env.get(name, default)
    if not isinstance(value, str) or not re.fullmatch(r"0|[1-9][0-9]{0,19}", value) or int(value) > MAX_QUANTITY:
        raise ValueError(f"{name} must be a nonnegative decimal integer in signed 64-bit range")
    if value == "0" and default is None:
        raise ValueError(f"{name} must be positive")
    return int(value)


def owner_inputs(documents):
    owners = [
        doc for doc in documents
        if doc and doc.get("kind") == "StatefulSet"
        and doc["metadata"].get("labels", {}).get("app.kubernetes.io/name") == "forge-cache"
    ]
    if len(owners) != 1:
        raise ValueError("expected one rendered Forge Cache StatefulSet")
    owner, = owners
    spec = owner["spec"]
    pod = spec["template"]["spec"]
    containers = pod["containers"]
    if (spec.get("replicas", "1") not in ("0", "1") or spec.get("ordinals", {}).get("start", "0") != "0"
            or len(containers) != 1 or pod.get("resources")):
        raise ValueError("expected a single Forge owner at ordinal zero or its maintenance state")
    cache, = containers
    if (cache.get("name") != "cache" or cache.get("command") != ["forge-service"]
            or cache.get("args") != ["/data", "9092"] or cache.get("envFrom")):
        raise ValueError("expected the chart's direct owner entrypoint and explicit environment")
    if cache["volumeMounts"] != [{"name": "data", "mountPath": "/data"}]:
        raise ValueError("expected the chart's data volume mounted at /data")
    resources = cache.get("resources", {})
    init = pod.get("initContainers", [])
    if init and (len(init) != 1 or init[0]["name"] != "require-existing-store"
                 or init[0].get("resources", {}) != resources):
        raise ValueError("expected the chart's optional store guard with the owner's resource settings")
    env = {}
    for item in cache.get("env", []):
        name = item["name"]
        if name in env:
            raise ValueError(f"duplicate environment variable {name}")
        if "valueFrom" in item:
            raise ValueError(f"expected a literal environment value for {name}")
        env[name] = item.get("value", "")
    if env.get("FORGE_PREFILL_SOURCE", "0") != "0":
        raise ValueError("expected a standard serving owner with prefill enumeration disabled")
    return owner["metadata"]["name"], spec, pod, resources, env


def claim_storage(owner, spec, pod):
    templates = spec.get("volumeClaimTemplates", [])
    volumes = [volume for volume in pod.get("volumes", []) if volume["name"] == "data"]
    if templates:
        if volumes or len(templates) != 1 or templates[0]["metadata"]["name"] != "data":
            raise ValueError("expected one generated data claim")
        request = quantity(templates[0]["spec"]["resources"]["requests"]["storage"])
        return f"data-{owner}-0", request
    claim = volumes[0].get("persistentVolumeClaim", {}) if len(volumes) == 1 else {}
    if not claim.get("claimName") or claim.get("readOnly", "false") != "false":
        raise ValueError("expected one writable supplied data claim")
    return claim["claimName"], None


def memory_terms(objects, parts, tracking, retaining):
    slots = min(objects, parts)
    # An association requires one action and one nonempty output. Their
    # product is largest at an even split of the available combined slots.
    edges = min(DEPENDENCY_EDGES, slots * ACTION_OUTPUTS, slots * OUTPUT_FANOUT, slots**2 // 4)
    unary = SERVICE_LIMITS["admitted_unary_calls"]
    return {
        # Owner RPC limits in main.rs, bytestream.rs and incoming/admission.rs.
        "bytestream_payloads": SERVICE_LIMITS["active_bytestream_transfers"] * OBJECT_BYTES,
        "batch_payloads": unary * BATCH_BYTES,
        "unary_decode_messages": unary * UNARY_CAS_DECODE_BYTES,
        # A receive credit models byte exposure, independently of heap usage.
        "connection_receive_windows": SERVICE_LIMITS["grpc_connections"] * CONNECTION_WINDOW_BYTES,
        "redb_configured_cache": 16 * MIB,
        # Count field widths only. Trees, vectors, allocator and audit scratch
        # space are excluded. Each tracked extent uses no more than one part.
        "tracked_extent_fields": parts * (8 + 32 + 4 + 4) if tracking else 0,
        "tracked_dependency_fields": (edges * (32 + 32 + 8) + min(edges, slots) * (32 + 4)) if tracking else 0,
        "retention_fields": slots * (32 + 32 + 1) if retaining else 0,
    }


def resource_plan(resources, estimate, cpu_target, memory_target, errors, warnings):
    report = {}
    for name, unit, scale, target in (
        ("cpu", "cpu_millicores", 1000, cpu_target),
        ("memory", "memory_bytes", 1, memory_target),
    ):
        label = "CPU" if name == "cpu" else name
        request, limit = [
            quantity(resources[scope][name]) if name in resources.get(scope, {}) else None
            for scope in ("requests", "limits")
        ]
        if request is not None and limit is not None and request > limit:
            errors.append(f"{label} request exceeds its limit")
        if request in (None, 0):
            warnings.append(f"{label} request is unset or zero in the manifest")
        if name == "memory" and limit in (None, 0):
            warnings.append("memory limit is unset or zero in the manifest")
        for field, configured in (("request", request), ("limit", limit)):
            if configured is None:
                continue
            if name == "memory" and 0 < configured < estimate:
                warnings.append(f"memory {field} is below the selected allocation estimate")
            if target is not None and configured < target:
                warnings.append(f"{label} {field} is below the supplied target")
        report[unit] = {"request": rounded_amount(request, scale), "limit": rounded_amount(limit, scale)}
    return report


def plan(documents, *, pvc_capacity=None, disk_overhead=None, cpu_target=None, memory_target=None):
    owner, spec, pod, resources, env = owner_inputs(documents)
    quota = number_in_env(env, "FORGE_MAX_BYTES")
    min_free = number_in_env(env, "FORGE_MIN_FREE_BYTES", default="0")
    if min_free % MIB:
        raise ValueError("FORGE_MIN_FREE_BYTES must be expressed in whole MiB for a rendered Helm owner")
    objects = number_in_env(env, "FORGE_MAX_OBJECTS")
    parts = number_in_env(env, "FORGE_MAX_PARTS")
    retention = env.get("FORGE_RETENTION", "off")
    track = env.get("FORGE_TRACK_OWNERS", "0")
    if retention not in ("off", "fifo", "second-chance") or track not in ("0", "1"):
        raise ValueError("invalid retention policy or ownership tracking flag")
    retaining = retention != "off"
    tracking = retaining or track == "1"
    errors, warnings = [], []
    if track == "1" and "FORGE_INVENTORY_PORT" not in env:
        errors.append("ownership inspection requires an inventory listener")
    if tracking and parts > OWNERSHIP_PARTS:
        errors.append(f"ownership tracking and retention require a part quota of at most {OWNERSHIP_PARTS}")

    terms = memory_terms(objects, parts, tracking, retaining)
    estimate = sum(terms.values())
    report = resource_plan(resources, estimate, cpu_target, memory_target, errors, warnings)

    claim, requested = claim_storage(owner, spec, pod)
    if requested is not None and requested <= quota:
        errors.append("generated PVC request must exceed the configured cache byte quota")
    if pvc_capacity is not None and pvc_capacity <= quota:
        errors.append("supplied PVC capacity must exceed the configured cache byte quota")
    if min_free and requested is not None and min_free >= requested:
        errors.append("runtime free-space brake must be below the generated PVC request")
    if min_free and pvc_capacity is not None and min_free >= pvc_capacity:
        errors.append("runtime free-space brake must be below the supplied PVC capacity")
    # Keep the live action result bytes inside the existing byte quota. Model
    # each slot by the larger fixed action row fields and each part by one
    # manifest digest plus one unique chunk row's fixed fields.
    index_fields = 72 * min(objects, parts) + (32 + 44) * parts
    selected_capacity = pvc_capacity if pvc_capacity is not None else requested
    headroom = None if selected_capacity is None else selected_capacity - quota
    if headroom is None:
        warnings.append("supplied claim capacity is unknown. Supply its verified capacity for a headroom check")
        if min_free:
            warnings.append("cannot check the runtime free-space brake against an unverified claim capacity")
    elif headroom > 0:
        if headroom < index_fields:
            warnings.append("PVC headroom is below the live index field estimate")
        if disk_overhead is not None and headroom < disk_overhead:
            warnings.append("PVC headroom is below the supplied overhead allowance")
        if headroom <= min_free < selected_capacity:
            warnings.append("runtime free-space brake can stop writes before the logical quota")

    return {
        "owner": owner,
        "resources": report,
        "limits": {
            "cache_bytes": str(quota), "minimum_free_bytes": str(min_free),
            "objects": str(objects), "parts": str(parts),
            "retention": retention, "tracks_owners": tracking,
            "ownership_part_limit": OWNERSHIP_PARTS if tracking else None,
            **SERVICE_LIMITS,
        },
        "memory_estimate_bytes": {name: str(value) for name, value in {**terms, "total_selected": estimate}.items()},
        "pvc": {
            "claim": claim, "requested_bytes": rounded_amount(requested),
            "capacity_bytes": rounded_amount(pvc_capacity), "headroom_bytes": rounded_amount(headroom),
            "live_index_fields_bytes": str(index_fields), "overhead_allowance_bytes": rounded_amount(disk_overhead),
        },
        "targets": {"cpu_millicores": rounded_amount(cpu_target, 1000), "memory_bytes": rounded_amount(memory_target)},
        "errors": errors,
        "warnings": warnings,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=argparse.FileType("rb"), help="rendered Helm manifest or - for stdin")
    parser.add_argument("--cpu-target", help="CPU budget for the measured workload")
    parser.add_argument("--memory-target", help="memory budget for the measured workload")
    parser.add_argument("--pvc-capacity", help="verified capacity of the bound volume")
    parser.add_argument("--disk-overhead", help="additional volume allowance for index and filesystem overhead")
    args = parser.parse_args()
    try:
        raw = args.manifest.read(MIB + 1)
        if len(raw) > MIB:
            raise ValueError("rendered manifest exceeds 1 MiB")
        # BaseLoader preserves lexical quantities instead of rounding YAML floats.
        targets = {name: quantity(value) for name, value in vars(args).items()
                   if name != "manifest" and value is not None}
        result = plan(yaml.load_all(raw, Loader=yaml.BaseLoader), **targets)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, yaml.YAMLError) as error:
        parser.exit(1, f"Owner resource check failed: {error}\n")
    print(json.dumps(result, indent=2))
    return bool(result["errors"])


if __name__ == "__main__":
    sys.exit(main())
