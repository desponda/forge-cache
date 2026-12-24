"""Offline expectations for the owner sizing model and its command."""
import json
from pathlib import Path
import runpy
import subprocess
import sys
import unittest

import yaml


CHECKER = Path(__file__).with_name("check-owner-resources.py")
MIB = 1 << 20
GIB = 1 << 30


def manifest(*, retention="off", track=False, claim=None, quota=GIB, objects=65536, parts=262144):
    env = {
        "FORGE_MAX_BYTES": str(quota),
        "FORGE_MAX_OBJECTS": str(objects),
        "FORGE_MAX_PARTS": str(parts),
    }
    if retention != "off":
        env["FORGE_RETENTION"] = retention
    if track:
        env.update(FORGE_INVENTORY_PORT="9093", FORGE_TRACK_OWNERS="1")
    cache = {
        "name": "cache",
        "command": ["forge-service"],
        "args": ["/data", "9092"],
        "env": [{"name": name, "value": value} for name, value in env.items()],
        "resources": {
            "requests": {"cpu": "250m", "memory": "512Mi"},
            "limits": {"memory": "2Gi"},
        },
        "volumeMounts": [{"name": "data", "mountPath": "/data"}],
    }
    pod = {"containers": [cache]}
    spec = {"replicas": 1, "template": {"spec": pod}}
    if claim:
        pod["volumes"] = [{"name": "data", "persistentVolumeClaim": {"claimName": claim}}]
    else:
        spec["volumeClaimTemplates"] = [{
            "metadata": {"name": "data"},
            "spec": {"resources": {"requests": {"storage": "8Gi"}}},
        }]
    owner = {
        "kind": "StatefulSet",
        "metadata": {"name": "forge-fixture", "labels": {"app.kubernetes.io/name": "forge-cache"}},
        "spec": spec,
    }
    return owner, cache


class OwnerSizing(unittest.TestCase):
    def check(self, owner, *args, expected=0):
        result = subprocess.run(
            [sys.executable, str(CHECKER), "-", *args],
            input=yaml.safe_dump(owner),
            text=True, capture_output=True, timeout=5,
        )
        self.assertEqual(result.returncode, expected, (result.stdout, result.stderr))
        return json.loads(result.stdout) if result.stdout else result.stderr

    def test_exact_resource_quantities(self):
        from fractions import Fraction

        parse = runpy.run_path(str(CHECKER))["quantity"]
        cases = {
            "0.250": Fraction(1, 4),
            "250m": Fraction(1, 4),
            "0.25m": Fraction(1, 4000),
            "1.5Gi": Fraction(3 * (1 << 29)),
            "128e6": Fraction(128_000_000),
            "1.5E": Fraction(1_500_000_000_000_000_000),
            "2e-3": Fraction(1, 500),
        }
        for literal, want in cases.items():
            with self.subTest(literal=literal):
                self.assertEqual(parse(literal), want)
        for literal in ("-250m", "NaN", "2GB", "1e999999999", "9Ei", "250 m", "true"):
            with self.subTest(literal=literal), self.assertRaises(ValueError):
                parse(literal)

    def test_default_capacity_and_payload_terms(self):
        owner, _ = manifest()
        report = self.check(owner)
        self.assertEqual(report["resources"], {
            "cpu_millicores": {"request": "250", "limit": None},
            "memory_bytes": {"request": str(512 * MIB), "limit": str(2 * GIB)},
        })
        self.assertEqual(report["memory_estimate_bytes"]["bytestream_payloads"], str(64 * MIB))
        self.assertEqual(report["memory_estimate_bytes"]["batch_payloads"], str(24 * MIB))
        self.assertEqual(report["memory_estimate_bytes"]["total_selected"], str(152 * MIB))
        self.assertEqual(report["limits"]["object_bytes"], str(16 * MIB))
        self.assertEqual(report["limits"]["batch_bytes"], str(3 * MIB))
        self.assertEqual(report["limits"]["action_result_bytes"], str(MIB))
        self.assertEqual(report["limits"]["minimum_free_bytes"], "0")
        self.assertEqual(report["pvc"]["headroom_bytes"], str(7 * GIB))
        self.assertEqual(report["pvc"]["live_index_fields_bytes"], "24641536")
        self.assertEqual(report["errors"], [])

    def test_tracked_and_retaining_estimates_use_effective_slots(self):
        tracked, _ = manifest(track=True, objects=12, parts=20)
        retaining, _ = manifest(retention="second-chance", objects=12, parts=20)
        observation = self.check(tracked)["memory_estimate_bytes"]
        retention = self.check(retaining)["memory_estimate_bytes"]
        self.assertEqual(observation["tracked_extent_fields"], "960")
        self.assertEqual(observation["tracked_dependency_fields"], str(36 * 72 + 12 * 36))
        self.assertEqual(observation["retention_fields"], "0")
        self.assertEqual(retention["retention_fields"], "780")
        invalid, _ = manifest(retention="fifo", parts=262145)
        self.assertIn("262144", " ".join(self.check(invalid, expected=1)["errors"]))

    def test_compare_exact_requests_and_limits(self):
        owner, cache = manifest()
        cache["resources"] = {
            "requests": {"cpu": "250.5m", "memory": "1.0001Gi"},
            "limits": {"cpu": "0.2504", "memory": "1Gi"},
        }
        report = self.check(owner, expected=1)
        self.assertIn("CPU request exceeds", " ".join(report["errors"]))
        self.assertIn("memory request exceeds", " ".join(report["errors"]))
        self.assertEqual(report["resources"]["cpu_millicores"]["request"], "251")
        self.assertEqual(report["resources"]["cpu_millicores"]["limit"], "251")

    def test_estimates_and_operator_targets_warn_without_refusal(self):
        owner, cache = manifest()
        cache["resources"] = {
            "requests": {"cpu": "100m", "memory": "32Mi"},
            "limits": {"cpu": "200m", "memory": "96Mi"},
        }
        report = self.check(owner, "--cpu-target", "300m", "--memory-target", "256Mi",
                            "--disk-overhead", "8Gi")
        self.assertEqual(report["errors"], [])
        warnings = " ".join(report["warnings"])
        self.assertIn("CPU limit is below the supplied target", warnings)
        self.assertIn("memory limit is below the selected allocation estimate", warnings)
        self.assertIn("memory limit is below the supplied target", warnings)
        self.assertIn("PVC headroom is below the supplied overhead allowance", warnings)

    def test_existing_claim_measurement_and_generated_refusal(self):
        owner, _ = manifest(claim="bound-cache")
        report = self.check(owner)
        self.assertIsNone(report["pvc"]["headroom_bytes"])
        self.assertIsNone(report["pvc"]["requested_bytes"])
        self.assertEqual(self.check(owner, "--pvc-capacity", "2Gi")["pvc"]["headroom_bytes"], str(GIB))
        self.assertTrue(self.check(owner, "--pvc-capacity", "1Gi", expected=1)["errors"])
        generated, _ = manifest(quota=8 * GIB)
        self.assertTrue(self.check(generated, "--pvc-capacity", "16Gi", expected=1)["errors"])
        undersized, _ = manifest(quota=8 * GIB - MIB)
        estimate = self.check(undersized)
        self.assertEqual(estimate["pvc"]["headroom_bytes"], str(MIB))
        self.assertIn("PVC headroom is below the live index field estimate", estimate["warnings"])

    def test_malformed_or_out_of_scope_manifest_is_refused(self):
        owner, cache = manifest()
        cache["resources"]["requests"]["memory"] = "512MB"
        self.assertIn("invalid quantity", self.check(owner, expected=1))
        owner, cache = manifest()
        cache["env"].append(cache["env"][0])
        self.assertIn("duplicate", self.check(owner, expected=1))
        owner, _ = manifest()
        owner["spec"]["replicas"] = 2
        self.assertIn("single", self.check(owner, expected=1))
        owner, _ = manifest()
        owner["spec"]["ordinals"] = {"start": 1}
        self.assertIn("ordinal zero", self.check(owner, expected=1))
        owner, cache = manifest()
        cache["env"].append({"name": "FORGE_PREFILL_SOURCE", "value": "1"})
        self.assertIn("prefill", self.check(owner, expected=1))

    def test_runtime_brake_is_independent_of_nominal_headroom(self):
        owner, cache = manifest()
        cache["env"].append({"name": "FORGE_MIN_FREE_BYTES", "value": str(7680 * MIB)})
        report = self.check(owner)
        self.assertEqual(report["limits"]["minimum_free_bytes"], str(7680 * MIB))
        self.assertEqual(report["pvc"]["headroom_bytes"], str(7 * GIB))
        self.assertIn("runtime free-space brake can stop writes before the logical quota", report["warnings"])
        cache["env"][-1]["value"] = str(8 * GIB)
        self.assertIn("runtime free-space brake must be below the generated PVC request",
                      self.check(owner, "--pvc-capacity", "16Gi", expected=1)["errors"])
        cache["env"][-1]["value"] = str(MIB + 1)
        self.assertIn("whole MiB", self.check(owner, expected=1))

    def test_supplied_claim_brake_refusal_uses_verified_capacity(self):
        owner, cache = manifest(claim="bound-cache")
        cache["env"].append({"name": "FORGE_MIN_FREE_BYTES", "value": str(2 * GIB)})
        report = self.check(owner)
        self.assertIsNone(report["pvc"]["headroom_bytes"])
        self.assertIn("cannot check the runtime free-space brake", " ".join(report["warnings"]))
        self.assertIn("runtime free-space brake must be below the supplied PVC capacity",
                      self.check(owner, "--pvc-capacity", "2Gi", expected=1)["errors"])
        self.assertEqual(self.check(owner, "--pvc-capacity", "4Gi")["warnings"], [])


if __name__ == "__main__":
    unittest.main()
