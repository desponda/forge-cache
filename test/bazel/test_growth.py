"""Offline tests of the weighted-growth Bazel harness."""
import argparse
from contextlib import ExitStack, redirect_stdout
from hashlib import sha256
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import check


OWNERS = [f"owner-{i}" for i in range(9)]
PORTS = dict(zip(OWNERS, range(41000, 41009)))
PORTS["actions"] = 41020
DASHBOARDS = {"owner-7": 41009, "owner-8": 41010}
RESTART_DASHBOARD = 41011
SHARDS = ("41000,41001,41002", "41003,41004,41005", "41006,41007,41008")
LAYOUT = (
    "generation=2\n"
    "group=0 ports=41000,41001,41002 weight=1 buckets=16384\n"
    "group=1 ports=41003,41004,41005 weight=1 buckets=16384\n"
    "group=2 ports=41006,41007,41008 weight=2 buckets=32768\n"
)
PHASES = (
    "growth-cold", "growth-warm", "growth-degraded-warm",
    "growth-degraded-edit", "growth-degraded-edited-warm", "growth-restarted-warm",
)
MOVED_BUNDLES = (b"// shared version one\n// admin version one\n", b"// isolated version one\n")
EDITED_BUNDLE = b"// shared version one\n// admin edited during outage\n"
EDITED_INDEX = b"52\n"
ORIGIN = 'forge_cache_bytestream_reads_total{role="origin"}'
JOINED = 'forge_cache_bytestream_reads_total{role="joined"}'
BATCH_HITS = 'forge_cache_batch_read_blobs_items_total{outcome="hit"}'
BATCH_BYTES = "forge_cache_batch_read_blobs_verified_bytes_total"
CHILD = "import sys, time; print(sys.argv[1], flush=True); time.sleep(30)"


def cas_row(data):
    return {"kind": "cas", "hash": sha256(data).hexdigest(), "sizeBytes": len(data)}


def inventory_page(*items, cursor=None, snapshot="restarted-owner"):
    return {"snapshot": snapshot, "items": list(items), "nextCursor": cursor}


class GrowthTest(unittest.TestCase):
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
        self.commands = []
        self.sockets = []
        self.outputs = {}
        self.layout = LAYOUT
        self.moved = 2
        self.sample = {ORIGIN: 2, JOINED: 0, BATCH_HITS: 0, BATCH_BYTES: 0}
        self.after = {ORIGIN: 6, JOINED: 0, BATCH_HITS: 0, BATCH_BYTES: 0}
        self.after_second = {}
        self.scrapes = 0
        self.inventory_requests = []
        self.repair_pages = [
            ("/api/inventory", 200, inventory_page(cas_row(EDITED_BUNDLE), cas_row(EDITED_INDEX)))
        ]
        self.fail_restart = False
        self.exit_during = {}
        self.corrupt_output = False
        self.stale_output_link = False
        self.miss = False
        self.real_popen = subprocess.Popen
        self.real_stop = check.stop
        stack.enter_context(patch.object(check, "args", argparse.Namespace(
            jobs=3, cluster=False, rolling_restart=False, weighted_growth=True,
        ), create=True))
        stack.enter_context(patch.object(check.subprocess, "Popen", self.start))
        stack.enter_context(patch.object(check.subprocess, "run", self.command))
        stack.enter_context(patch.object(check.socket, "socket", self.reserve))
        stack.enter_context(patch.object(check, "HTTPConnection", self.dashboard))
        stack.enter_context(patch.object(check, "stop", self.stop))
        self.stdout = stack.enter_context(redirect_stdout(io.StringIO()))

    def reserve(self):
        self.assertEqual(self.live(), set(OWNERS[:6]) | {"actions"})
        sock = Reservation(41006 + len(self.sockets))
        self.sockets.append(sock)
        return sock

    def live(self):
        return {name for name, process in self.active.items() if process.poll() is None}

    def stop(self, process):
        self.assertNotIn(process, self.stopped)
        self.real_stop(process)
        self.stopped.add(process)

    def start(self, command, *, cwd, env, stdout):
        self.assertEqual(cwd, self.root)
        router = command[1] == "cluster"
        path, port = command[2:4] if router else command[1:]
        name = path.name
        self.assertTrue(path.is_dir())
        self.assertNotIn(name, self.live())
        expanded_router = router and command[4:] == list(SHARDS)
        if router and not expanded_router:
            self.assertEqual(command[4:], list(SHARDS[:2]))
        self.assertEqual(env.get("FORGE_MIRROR_ACKS"), "2" if expanded_router else None)
        restarted = name == "owner-6" and name in self.active
        inventory_port = str(DASHBOARDS[name]) if name in DASHBOARDS else None
        if restarted:
            inventory_port = "0"
        self.assertEqual(env.get("FORGE_INVENTORY_PORT"), inventory_port)
        if port != "0":
            self.assertEqual(port, str(PORTS[name]))
            self.assertTrue(all(sock.closed for sock in self.sockets))
        line = f"127.0.0.1:{PORTS[name]}"
        if restarted:
            line += f" inventory=127.0.0.1:{RESTART_DASHBOARD}"
        elif name in DASHBOARDS:
            line += f" inventory=127.0.0.1:{DASHBOARDS[name]}"
        if self.fail_restart and name == "owner-6" and name in self.active:
            line = "invalid startup"
        process = self.real_popen([sys.executable, "-c", CHILD, line], stdout=stdout)
        self.addCleanup(self.real_stop, process)
        self.children.append(process)
        self.active[name] = process
        self.launches.append((name, port, path))
        return process

    def command(self, argv, *, cwd, check, timeout, **kwargs):
        self.assertTrue(check)
        if argv[0] == "bazel":
            self.assertEqual(timeout, 90)
            self.bazel(argv, cwd)
            return
        self.assertEqual(timeout, 30)
        self.assertFalse(self.live())
        self.assertEqual(len(self.sockets), 5)
        self.assertFalse(any(sock.closed for sock in self.sockets))
        self.commands.append(argv[1])
        actions = self.root / "actions"
        if argv[1] == "grow":
            self.assertEqual(argv, [self.binary, "grow", actions, "2", SHARDS[2],
                                    *(self.root / name for name in OWNERS)])
            for dest in argv[-3:]:
                self.assertEqual(list(dest.iterdir()), [])
            output = f"generation=2 moved_objects={self.moved} copies=3"
        else:
            self.assertEqual(argv, [self.binary, "inspect-cluster", actions])
            output = self.layout
        return subprocess.CompletedProcess(argv, 0, stdout=output)

    def bazel(self, argv, workspace):
        self.assertEqual(workspace, self.root / "fixture")
        self.assertIn("--batch", argv)
        self.assertIn("--ignore_all_rc_files", argv)
        self.assertIn("--remote_download_outputs=all", argv)
        self.assertIn("--remote_cache=grpc://127.0.0.1:41020", argv)
        base, log = (
            Path(next(arg.split("=", 1)[1] for arg in argv if arg.startswith(flag)))
            for flag in ("--output_base=", "--execution_log_json_file=")
        )
        base.mkdir()
        phase = base.name
        self.assertEqual(phase, PHASES[len(self.phases)])
        self.phases.append(phase)
        expected = set(OWNERS[:6] if phase in PHASES[:2] else OWNERS) | {"actions"}
        if phase.startswith("growth-degraded-"):
            expected.remove("owner-6")
        self.assertEqual(self.live(), expected)
        if phase in self.exit_during:
            process = self.active[self.exit_during[phase]]
            process.kill()
            process.wait(timeout=5)
        link = workspace / "bazel-bin"
        if not (self.stale_output_link and phase == "growth-degraded-warm"):
            link.unlink(missing_ok=True)
            link.symlink_to(base, target_is_directory=True)
        shared = (workspace / "shared.js").read_bytes()
        rows = []
        for app in ("admin", "shop", "isolated"):
            data = (shared if app != "isolated" else b"") + (workspace / f"{app}.js").read_bytes()
            for suffix, mnemonic, content in (
                ("bundle", "BundleJS", data), ("sources", "SourceIndex", f"{len(data)}\n".encode()),
            ):
                name = f"{app}.{suffix}"
                hit = self.outputs.get(name) == data
                self.outputs[name] = data
                if phase == "growth-degraded-warm" and name == "admin.bundle":
                    hit = hit and not self.miss
                    if self.corrupt_output:
                        content = b"bad bytes"
                (base / name).write_bytes(content)
                rows.append(dict(mnemonic=mnemonic, listedOutputs=[name], cacheHit=hit,
                                 runner="remote cache hit" if hit else "local"))
        log.write_text("\n".join(map(json.dumps, rows)))

    def dashboard(self, host, port, timeout):
        if port == RESTART_DASHBOARD:
            self.assertEqual(host, "127.0.0.1")
            self.assertGreater(timeout, 0)
            self.assertLessEqual(timeout, 5)
            self.assertEqual(self.phases, list(PHASES[:-1]))
            self.assertEqual(self.live(), set(OWNERS) | {"actions"})
            position = min(len(self.inventory_requests), len(self.repair_pages) - 1)
            path, status, page = self.repair_pages[position]
            self.inventory_requests.append(path)
            return Dashboard(path, json.dumps(page).encode(), status)
        self.assertEqual((host, timeout), ("127.0.0.1", 5))
        self.assertIn(port, DASHBOARDS.values())
        sample = self.after if "growth-degraded-warm" in self.phases else self.sample
        self.scrapes += 1
        if port == DASHBOARDS["owner-8"]:
            sample = dict.fromkeys(sample, 0)
            if "growth-degraded-warm" in self.phases:
                sample.update(self.after_second)
        body = "".join(f"{metric} {value}\n" for metric, value in sample.items())
        return Dashboard("/metrics", body.encode())

    def run_fixture(self):
        try:
            check.run(self.root, self.binary)
        finally:
            self.assertEqual(self.stopped, set(self.children))
            self.assertTrue(all(child.poll() is not None and child.stdout.closed for child in self.children))
            self.assertTrue(all(sock.closed for sock in self.sockets))

    def test_bytestream_replay_and_restart(self):
        self.run_fixture()
        self.assertEqual(self.phases, list(PHASES))
        self.assertEqual(self.commands, ["grow", "inspect-cluster"])
        self.assertEqual(self.scrapes, 4)
        self.assertEqual(self.inventory_requests, ["/api/inventory"])
        first, restarted = [launch for launch in self.launches if launch[0] == "owner-6"]
        self.assertEqual(first, restarted)
        self.assertEqual(len(self.children), 18)

    def test_batch_transfers_have_separate_counters(self):
        self.after[ORIGIN] = self.sample[ORIGIN] + 2
        self.after[BATCH_HITS] = 2
        self.after[BATCH_BYTES] = sum(map(len, MOVED_BUNDLES))
        self.run_fixture()
        self.assertIn("2 ByteStream origin attempts, 2 batch hits and 67 verified batch bytes", self.stdout.getvalue())

    def test_lookup_only_and_joined_reads_do_not_prove_transfer(self):
        self.after[ORIGIN] = self.sample[ORIGIN] + 2
        self.after[JOINED] = 50
        with self.assertRaisesRegex(AssertionError, "growth-degraded-warm"):
            self.run_fixture()

    def test_batch_count_without_verified_bytes_does_not_prove_transfer(self):
        self.after[ORIGIN] = self.sample[ORIGIN] + 2
        self.after[BATCH_HITS] = 2
        with self.assertRaisesRegex(AssertionError, "growth-degraded-warm"):
            self.run_fixture()

    def test_cas_batch_cannot_replace_action_validation(self):
        self.after[ORIGIN] = self.sample[ORIGIN]
        self.after[BATCH_HITS] = 20
        self.after[BATCH_BYTES] = 10000
        with self.assertRaisesRegex(AssertionError, "growth-degraded-warm"):
            self.run_fixture()

    def test_mixed_transfers(self):
        self.after[ORIGIN] = self.sample[ORIGIN] + 3
        self.after[BATCH_HITS] = 1
        self.after[BATCH_BYTES] = min(map(len, MOVED_BUNDLES))
        self.run_fixture()

    def test_no_new_shard_activity_fails(self):
        self.after = dict(self.sample)
        with self.assertRaisesRegex(AssertionError, "growth-degraded-warm"):
            self.run_fixture()

    def test_counter_reset_cannot_be_hidden_by_another_owner(self):
        self.after[ORIGIN] = 0
        self.after_second[ORIGIN] = 10
        with self.assertRaisesRegex(AssertionError, "read counters regressed"):
            self.run_fixture()

    def test_missing_metric(self):
        del self.after[BATCH_BYTES]
        with self.assertRaisesRegex(AssertionError, BATCH_BYTES):
            self.run_fixture()

    def test_bad_layout(self):
        self.layout = self.layout.replace("weight=2 buckets=32768", "weight=1 buckets=32768")
        with self.assertRaises(AssertionError):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:2]))

    def test_stale_generation(self):
        self.layout = self.layout.replace("generation=2", "generation=1")
        with self.assertRaises(AssertionError):
            self.run_fixture()
        self.assertEqual(len(self.children), 7)

    def test_missing_migration(self):
        self.moved = 1
        with self.assertRaisesRegex(AssertionError, "moved_objects=1"):
            self.run_fixture()
        self.assertEqual(self.commands, ["grow"])

    def test_failed_restart_does_not_replay_build(self):
        self.fail_restart = True
        with self.assertRaises(AssertionError):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:-1]))

    def test_repair_retries_busy_inventory_and_uses_one_paged_snapshot(self):
        self.repair_pages = [
            ("/api/inventory", 503, None),
            ("/api/inventory", 200, inventory_page(cas_row(EDITED_BUNDLE), cursor="next+page")),
            ("/api/inventory?cursor=next%2Bpage", 200, inventory_page(cas_row(EDITED_INDEX))),
        ]
        self.run_fixture()
        self.assertEqual(self.inventory_requests, [path for path, _, _ in self.repair_pages])

    def test_repair_requires_both_edited_cas_rows(self):
        action = {**cas_row(EDITED_INDEX), "kind": "action"}
        self.repair_pages = [
            ("/api/inventory", 200, inventory_page(cas_row(EDITED_BUNDLE), action)),
        ]
        with patch.object(check, "REPAIR_TIMEOUT", 0.25):
            with self.assertRaisesRegex(AssertionError, r"repair.*admin\.sources"):
                self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:-1]))
        self.assertGreaterEqual(len(self.inventory_requests), 1)

    def test_repair_rejects_a_wrong_size_for_the_expected_digest(self):
        wrong = {**cas_row(EDITED_INDEX), "sizeBytes": 4}
        self.repair_pages = [
            ("/api/inventory", 200, inventory_page(cas_row(EDITED_BUNDLE), wrong)),
        ]
        with self.assertRaisesRegex(AssertionError, r"repair.*admin\.sources.*size"):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:-1]))

    def test_repair_cannot_combine_rows_from_different_snapshots(self):
        self.repair_pages = [
            ("/api/inventory", 200, inventory_page(cas_row(EDITED_BUNDLE), cursor="next")),
            ("/api/inventory?cursor=next", 200, inventory_page(cas_row(EDITED_INDEX), snapshot="other")),
        ]
        with self.assertRaisesRegex(AssertionError, "inventory snapshot"):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:-1]))

    def test_survivor_exit_aborts_before_restart(self):
        self.exit_during["growth-degraded-warm"] = "owner-7"
        with self.assertRaisesRegex(AssertionError, "services exited.*owner-7"):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:3]))
        self.assertEqual(len(self.children), 17)

    def test_restarted_process_must_stay_running_through_replay(self):
        self.exit_during["growth-restarted-warm"] = "owner-6"
        with self.assertRaisesRegex(AssertionError, "services exited.*owner-6"):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES))

    def test_unexpected_cache_miss(self):
        self.miss = True
        with self.assertRaisesRegex(AssertionError, "admin.bundle"):
            self.run_fixture()

    def test_corrupt_download(self):
        self.corrupt_output = True
        with self.assertRaises(AssertionError):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:3]))

    def test_stale_output_link_does_not_prove_materialization(self):
        self.stale_output_link = True
        with self.assertRaisesRegex(AssertionError, "outside the current output base"):
            self.run_fixture()
        self.assertEqual(self.phases, list(PHASES[:3]))


class Reservation:
    def __init__(self, port):
        self.port = port
        self.closed = False

    def __enter__(self):
        return self

    def bind(self, address):
        assert address == ("127.0.0.1", 0)

    def getsockname(self):
        return ("127.0.0.1", self.port)

    def __exit__(self, *_):
        self.closed = True


class Dashboard:
    def __init__(self, path, body, status=200):
        self.path = path
        self.body = body
        self.status = status

    def request(self, method, path):
        assert (method, path) == ("GET", self.path)

    def getresponse(self):
        response = io.BytesIO(self.body)
        response.status = self.status
        return response

    def close(self):
        pass


if __name__ == "__main__":
    unittest.main()
