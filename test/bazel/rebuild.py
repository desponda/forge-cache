"""Verify Bazel cache recovery after replacing a member on a disposable cluster."""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

import check


OUTPUTS = {f"{app}.{suffix}" for app in check.APPS for suffix in ("bundle", "sources")}
REBUILT_OUTPUTS = OUTPUTS - {"shop.bundle"}
EDITED_OUTPUTS = {"admin.bundle", "admin.sources"}


def verify_health(result, triples, generation, failures):
    expected_exit = 1 if failures else 0
    assert result.returncode == expected_exit, (result.returncode, result.stdout, result.stderr)
    report = json.loads(result.stdout)
    assert report["generation"] == generation, report
    assert len(report["groups"]) == len(triples), report
    for index, (group, ports) in enumerate(zip(report["groups"], triples)):
        assert (group["group"], group["ports"], group["weight"], group["buckets"]) == (
            index, ports, 1, 32768,
        ), group
        expected = [(port, failures.get(port, "ok")) for port in ports]
        assert [(owner["port"], owner["status"]) for owner in group["owners"]] == expected, group
        responding = sum(status == "ok" for _, status in expected)
        statuses = ("lost", "two_unavailable", "one_unavailable", "full")
        assert (group["responding_members"], group["status"]) == (responding, statuses[responding]), group


def run(root, binary):
    workspace = root / "fixture"
    workspace.mkdir()
    for name in ("BUILD.bazel", "bundle.bzl"):
        shutil.copyfile(check.HERE / name, workspace / name)
    (workspace / "WORKSPACE").write_text('workspace(name = "bundle_fixture")\n')
    for name in sorted(check.APPS | {"shared"}):
        (workspace / f"{name}.js").write_text(f"// {name} version one\n")

    env = {key: value for key, value in os.environ.items() if not key.startswith("FORGE_")}
    owners = [f"owner-{i}" for i in range(6)]
    retired, *survivors = owners[:3]
    actors = {"actions", *owners}
    degraded_actors = actors - {retired}
    replacement = "replacement"
    rebuilt_actors = degraded_actors | {replacement}
    servers = {}

    def shutdown(name):
        if name in servers:
            check.stop(servers[name])
            del servers[name]

    def verify_running(expected):
        assert set(servers) == expected, ("wrong running services", set(servers), expected)
        exited = {name: proc.returncode for name, proc in servers.items() if proc.poll() is not None}
        assert not exited, ("services exited", exited)

    with ExitStack() as cleanup:
        def start(name, port=0, shards=()):
            assert name not in servers, name
            store = root / name
            if port == 0:
                store.mkdir()
            else:
                assert store.is_dir(), store
            args = [binary, "cluster", store, str(port), *shards] if shards else [binary, store, str(port)]
            proc = subprocess.Popen(args, cwd=root, env=env, stdout=subprocess.PIPE)
            servers[name] = proc
            cleanup.callback(shutdown, name)
            endpoint = check.address(proc)
            # The dashboard-aware parser returns both endpoints.
            addr = endpoint[0] if isinstance(endpoint, tuple) else endpoint
            if port:
                assert addr == f"127.0.0.1:{port}", (name, addr, port)
            return addr

        def command(*args):
            return subprocess.run([binary, *args], cwd=root, env=env, capture_output=True,
                                  text=True, timeout=30)

        def health(generation, failures):
            verify_health(command("cluster-health", root / "actions"), triples, generation, failures)

        def replay(phase, expected, misses=()):
            verify_running(expected)
            base = root / phase
            assert not base.exists(), base
            check.build(root, router, phase, misses, index=True)
            out = (workspace / "bazel-bin").resolve()
            base = base.resolve()
            assert out == base or base in out.parents, (phase, "outside the current output base", out)
            verify_running(expected)
            return out

        ports = {name: int(start(name).split(":")[1]) for name in owners}
        triples = [[ports[name] for name in group] for group in (owners[:3], owners[3:])]
        shards = [",".join(map(str, group)) for group in triples]
        router = start("actions", shards=shards)
        router_port = int(router.split(":")[1])
        lost_port = ports[retired]
        health(1, {})
        cold = replay("rebuild-cold", actors, OUTPUTS)
        old_digests = {name: sha256((cold / name).read_bytes()).digest() for name in OUTPUTS}
        assert len(set(old_digests.values())) == len(OUTPUTS), old_digests
        assert {name for name, digest in old_digests.items() if digest[0] % 2 == 0} == REBUILT_OUTPUTS
        replay("rebuild-warm", actors)

        shutdown(retired)
        health(1, {lost_port: "transport_error"})
        replay("rebuild-loss-warm", degraded_actors)

        shutdown("actions")
        for name in survivors:
            shutdown(name)
        verify_running(set(owners[3:]))
        (root / replacement).mkdir(mode=0o700)
        result = command("rebuild", root / "actions", str(lost_port),
                         *(root / name for name in survivors), root / replacement)
        assert result.returncode == 0, (result.stdout, result.stderr)
        rebuilt = re.fullmatch(r"generation=2 rebuilt=(\d+)", result.stdout.strip())
        assert rebuilt and int(rebuilt[1]) >= len(REBUILT_OUTPUTS), result.stdout
        print(result.stdout.strip(), flush=True)

        for name in survivors:
            start(name, ports[name])
        # The retired store still has the old bytes but must fail the new pin.
        start(retired, lost_port)
        health(2, {lost_port: "identity_mismatch"})
        shutdown(retired)
        start(replacement, lost_port)
        health(2, {})
        start("actions", router_port, shards)

        # Leave the replacement as the only source for all five affected outputs.
        for name in survivors:
            shutdown(name)
        health(2, {ports[name]: "transport_error" for name in survivors})
        replay("rebuild-replacement-only-warm", rebuilt_actors - set(survivors))

        shutdown("actions")
        for name in survivors:
            start(name, ports[name])
        health(2, {})
        start("actions", router_port, shards)
        (workspace / "admin.js").write_text("// admin v2\n")
        edited = replay("rebuild-edited", rebuilt_actors, EDITED_OUTPUTS)
        for name in EDITED_OUTPUTS:
            digest = sha256((edited / name).read_bytes()).digest()
            assert digest not in old_digests.values() and digest[0] % 2 == 0, (name, digest.hex())
        replay("rebuild-edited-warm", rebuilt_actors)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--jobs", type=int, choices=(1, 3), default=3)
    options = parser.parse_args()
    if not __debug__:
        parser.error("Python assertions must be enabled")
    # The existing Bazel fixture reads its job count from the CLI namespace.
    check.args = options
    with tempfile.TemporaryDirectory(prefix="forge-bazel-rebuild-") as tmp:
        run(Path(tmp).resolve(), options.binary.resolve(strict=True))
