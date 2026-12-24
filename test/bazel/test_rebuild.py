"""Exercise the rebuild harness offline with real child-process lifetimes."""
import argparse
from contextlib import ExitStack, redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import rebuild


OWNERS = [f"owner-{i}" for i in range(6)]
PORTS = dict(zip(OWNERS, range(41000, 41006)), replacement=41000, actions=41010)
GROUPS = [[41000, 41001, 41002], [41003, 41004, 41005]]
PHASES = (
    "rebuild-cold", "rebuild-warm", "rebuild-loss-warm",
    "rebuild-replacement-only-warm", "rebuild-edited", "rebuild-edited-warm",
)
CHILD = "import sys, time; print(sys.argv[1], flush=True); time.sleep(30)"


class RebuildTest(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.binary = self.root / "forge"
        self.children = []
        self.stopped = set()
        self.active = {}
        self.launches = []
        self.phases = []
        self.health_observations = []
        self.generation = 1
        self.copied = 5
        self.cached = {}
        self.behavior = ""
        self.popen = subprocess.Popen
        self.stop = rebuild.check.stop
        stack.enter_context(patch.object(rebuild.check, "args", argparse.Namespace(jobs=3), create=True))
        stack.enter_context(patch.object(rebuild.check, "stop", self.reap))
        stack.enter_context(patch.object(rebuild.subprocess, "Popen", self.start))
        stack.enter_context(patch.object(rebuild.subprocess, "run", self.command))
        stack.enter_context(redirect_stdout(io.StringIO()))

    def live(self):
        return {name for name, proc in self.active.items() if proc.poll() is None}

    def start(self, args, *, cwd, env, stdout):
        self.assertEqual(cwd, self.root)
        self.assertFalse(any(key.startswith("FORGE_") for key in env))
        router = args[1] == "cluster"
        path, port = args[2:4] if router else args[1:]
        name = path.name
        self.assertNotIn(name, self.live())
        self.assertTrue(path.is_dir())
        if router:
            self.assertEqual(args[4:], ["41000,41001,41002", "41003,41004,41005"])
        if name in self.active or name == "replacement":
            self.assertEqual(port, str(PORTS[name]))
        else:
            self.assertEqual(port, "0")
        if name == "replacement":
            self.assertTrue((path / "initialized").exists())
            self.assertNotIn("owner-0", self.live())
        if name == "owner-0":
            self.assertNotIn("replacement", self.live())
        line = f"127.0.0.1:{PORTS[name]}"
        if name == "replacement" and self.behavior == "wrong-port":
            line = "127.0.0.1:41999"
        proc = self.popen([sys.executable, "-c", CHILD, line], stdout=stdout)
        self.addCleanup(self.stop, proc)
        self.children.append(proc)
        self.active[name] = proc
        self.launches.append((name, port))
        return proc

    def reap(self, proc):
        self.assertNotIn(proc, self.stopped)
        self.stop(proc)
        self.stopped.add(proc)

    def health(self):
        groups = []
        outcomes = {}
        live = self.live()
        for index, ports in enumerate(GROUPS):
            owners = []
            for port in ports:
                name = OWNERS[port - 41000]
                status = "ok" if name in live else "transport_error"
                if port == 41000 and self.generation == 2:
                    if "replacement" in live:
                        status = "ok"
                    elif name in live:
                        status = "ok" if self.behavior == "accepted-retired-pin" else "identity_mismatch"
                outcomes[port] = status
                owners.append(dict(port=port, status=status, elapsed_ms=1))
            responding = sum(owner["status"] == "ok" for owner in owners)
            groups.append(dict(group=index, ports=ports, weight=1, buckets=32768, owners=owners,
                               status=("lost", "two_unavailable", "one_unavailable", "full")[responding],
                               responding_members=responding))
        self.health_observations.append((self.generation, outcomes))
        if self.behavior == "wrong-layout":
            groups[0]["owners"] = list(reversed(groups[0]["owners"]))
        code = int(any(status != "ok" for status in outcomes.values()))
        return subprocess.CompletedProcess([], code, json.dumps(dict(generation=self.generation, groups=groups)), "")

    def command(self, args, *, cwd, timeout, **kwargs):
        if args[0] == "bazel":
            self.assertEqual(timeout, 90)
            self.assertTrue(kwargs["check"])
            self.bazel(args, cwd)
            return
        self.assertEqual(cwd, self.root)
        self.assertEqual(timeout, 30)
        self.assertFalse(any(key.startswith("FORGE_") for key in kwargs["env"]))
        self.assertEqual(args[2], self.root / "actions")
        if args[1] == "cluster-health":
            self.assertEqual(len(args), 3)
            return self.health()
        self.assertEqual(self.live(), set(OWNERS[3:]))
        self.assertEqual(args[1:], ["rebuild", self.root / "actions", "41000",
                                    self.root / "owner-1", self.root / "owner-2", self.root / "replacement"])
        self.assertTrue((self.root / "owner-0").is_dir())
        self.assertEqual(list(args[-1].iterdir()), [])
        if self.behavior == "failed-rebuild":
            return subprocess.CompletedProcess(args, 1, "", "test failure")
        (args[-1] / "initialized").touch()
        self.generation += 1
        generation = 1 if self.behavior == "stale-generation" else self.generation
        return subprocess.CompletedProcess(args, 0, f"generation={generation} rebuilt={self.copied}\n", "")

    def bazel(self, args, workspace):
        self.assertIn("--batch", args)
        self.assertIn("--ignore_all_rc_files", args)
        self.assertIn("--remote_download_outputs=all", args)
        self.assertIn("--remote_cache=grpc://127.0.0.1:41010", args)
        self.assertIn("--output_groups=+source_index", args)
        base, log = (
            Path(next(arg.split("=", 1)[1] for arg in args if arg.startswith(flag)))
            for flag in ("--output_base=", "--execution_log_json_file=")
        )
        base.mkdir()
        phase = base.name
        self.assertEqual(phase, PHASES[len(self.phases)])
        self.phases.append(phase)
        live = set(OWNERS) | {"actions"}
        if phase in PHASES[2:]:
            live.remove("owner-0")
        if phase in PHASES[3:]:
            live.add("replacement")
        if phase == "rebuild-replacement-only-warm":
            live -= {"owner-1", "owner-2"}
        self.assertEqual(self.live(), live)
        link = workspace / "bazel-bin"
        if not (self.behavior == "stale-output-root" and phase == "rebuild-replacement-only-warm"):
            link.unlink(missing_ok=True)
            link.symlink_to(base, target_is_directory=True)
        rows = []
        shared = (workspace / "shared.js").read_bytes()
        for app in ("admin", "shop", "isolated"):
            bundle = (shared if app != "isolated" else b"") + (workspace / f"{app}.js").read_bytes()
            for name, mnemonic, contents in (
                (f"{app}.bundle", "BundleJS", bundle),
                (f"{app}.sources", "SourceIndex", f"{len(bundle)}\n".encode()),
            ):
                hit = self.cached.get(name) == bundle
                self.cached[name] = bundle
                if phase == "rebuild-replacement-only-warm" and name == "admin.bundle":
                    if self.behavior == "missing-copy":
                        hit = False
                    if self.behavior == "corrupt-copy":
                        contents += b"bad"
                (base / name).write_bytes(contents)
                rows.append(dict(mnemonic=mnemonic, listedOutputs=[name], cacheHit=hit,
                                 runner="remote cache hit" if hit else "local"))
        log.write_text("\n".join(map(json.dumps, rows)))
        if self.behavior == "replacement-died" and phase == "rebuild-replacement-only-warm":
            proc = self.active["replacement"]
            proc.kill()
            proc.wait(timeout=5)

    def run_fixture(self):
        try:
            rebuild.run(self.root, self.binary)
        finally:
            self.assertEqual(self.stopped, set(self.children))
            self.assertTrue(all(proc.poll() is not None and proc.stdout.closed for proc in self.children))

    def test_rebuild_then_replay_on_replacement_alone(self):
        self.run_fixture()
        self.assertEqual(self.phases, list(PHASES))
        observed = [(g, {port: status for port, status in report.items() if status != "ok"})
                    for g, report in self.health_observations]
        self.assertEqual(observed, [
            (1, {}), (1, {41000: "transport_error"}), (2, {41000: "identity_mismatch"}), (2, {}),
            (2, {41001: "transport_error", 41002: "transport_error"}), (2, {}),
        ])
        self.assertEqual([p for name, p in self.launches if name == "actions"], ["0", "41010", "41010"])
        self.assertEqual([p for name, p in self.launches if name == "owner-0"], ["0", "41000"])
        self.assertEqual([p for name, p in self.launches if name == "replacement"], ["41000"])

    def test_dashboard_aware_address_parser(self):
        address = rebuild.check.address

        def with_dashboard_slot(proc):
            endpoint = address(proc)
            return endpoint if isinstance(endpoint, tuple) else (endpoint, None)

        with patch.object(rebuild.check, "address", with_dashboard_slot):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES))

    def test_stale_volume_must_fail_active_pin(self):
        self.behavior = "accepted-retired-pin"
        with self.assertRaises(AssertionError):
            self.run_fixture()
        self.assertNotIn(("replacement", "41000"), self.launches)

    def test_wrong_layout_cannot_pass_even_when_every_owner_is_ok(self):
        self.behavior = "wrong-layout"
        with self.assertRaises(AssertionError):
            self.run_fixture()
        self.assertEqual(self.phases, [])

    def test_failed_rebuild_keeps_destination_offline(self):
        self.behavior = "failed-rebuild"
        with self.assertRaisesRegex(AssertionError, "test failure"):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:3]))
        self.assertEqual(len(self.children), 7)

    def test_stale_rebuild_generation(self):
        self.behavior = "stale-generation"
        with self.assertRaisesRegex(AssertionError, "generation=1"):
            self.run_fixture()
        self.assertEqual(len(self.children), 7)

    def test_rebuild_copied_too_few_known_outputs(self):
        self.copied = 4
        with self.assertRaisesRegex(AssertionError, "rebuilt=4"):
            self.run_fixture()
        self.assertEqual(len(self.children), 7)

    def test_replacement_bound_to_wrong_port(self):
        self.behavior = "wrong-port"
        with self.assertRaisesRegex(AssertionError, "41999"):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:3]))

    def test_replacement_dies_during_replay(self):
        self.behavior = "replacement-died"
        with self.assertRaisesRegex(AssertionError, "services exited.*replacement"):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:4]))

    def test_missing_copy_cannot_pass_as_local_rebuild(self):
        self.behavior = "missing-copy"
        with self.assertRaisesRegex(AssertionError, "admin.bundle"):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:4]))

    def test_corrupt_copy_fails_despite_remote_hit(self):
        self.behavior = "corrupt-copy"
        with self.assertRaises(AssertionError):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:4]))

    def test_stale_output_tree_cannot_prove_recovery(self):
        self.behavior = "stale-output-root"
        with self.assertRaisesRegex(AssertionError, "outside the current output base"):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:4]))


if __name__ == "__main__":
    unittest.main()
