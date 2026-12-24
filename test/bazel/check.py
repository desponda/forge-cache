"""Verify remote action reuse on Linux with Bazel 7.6.1 on PATH."""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import select
import shutil
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent
APPS = {"admin", "shop", "isolated"}
SHARED_OUTPUTS = {"admin.bundle", "shop.bundle", "admin.sources", "shop.sources"}


def records(path):
    text = path.read_text()
    decoder = json.JSONDecoder()
    offset = 0
    while offset < len(text):
        if text[offset].isspace():
            offset += 1
            continue
        row, offset = decoder.raw_decode(text, offset)
        yield row


def build(root, addr, phase, misses, index=False):
    workspace = root / "fixture"
    log = root / (phase + ".json")
    command = [
        "bazel", "--ignore_all_rc_files", "--batch",
        f"--output_user_root={root / 'user'}", f"--output_base={root / phase}",
        "build", "--noenable_bzlmod", "--repository_disable_download",
        "--noshow_progress", "--color=no", f"--jobs={args.jobs}",
        "--noexperimental_remote_cache_async", f"--remote_cache=grpc://{addr}",
        f"--execution_log_json_file={log}", "--remote_download_outputs=all",
    ]
    if args.jobs == 1:
        command.append("--remote_max_connections=1")
    if index:
        command.append("--output_groups=+source_index")
    subprocess.run(command + ["//:all"], cwd=workspace, check=True, timeout=90)
    expected = {f"{app}.bundle" for app in APPS}
    if index:
        expected.update(f"{app}.sources" for app in APPS)
    seen = set()
    for row in records(log):
        if row.get("mnemonic") not in ("BundleJS", "SourceIndex"):
            continue
        [path] = row["listedOutputs"]
        name = Path(path).name
        assert name in expected and name not in seen, (phase, name)
        seen.add(name)
        hit = row.get("runner") == "remote cache hit"
        assert row["cacheHit"] == hit
        if not hit:
            assert row["runner"] in {"linux-sandbox", "processwrapper-sandbox", "local"}
        assert hit == (name not in misses), (phase, name, row.get("runner"))
    assert seen == expected, (phase, seen, expected)
    for app in APPS:
        prefix = b"" if app == "isolated" else (workspace / "shared.js").read_bytes()
        data = prefix + (workspace / (app + ".js")).read_bytes()
        out = workspace / "bazel-bin"
        assert (out / (app + ".bundle")).read_bytes() == data
        size = out / (app + ".sources")
        if index:
            assert size.read_bytes() == f"{len(data)}\n".encode()
        else:
            assert not size.exists()
    print(f"{phase}: {len(seen) - len(misses)} remote hits, {len(misses)} executions", flush=True)


def stop(server):
    try:
        server.kill()
        server.wait(timeout=5)
    finally:
        server.stdout.close()


def address(server):
    # A partial line must not turn a startup timeout into a blocking readline.
    deadline = time.monotonic() + 10
    line = bytearray()
    while not line.endswith(b"\n"):
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([server.stdout], [], [], remaining)[0]:
            raise TimeoutError("cache failed to start")
        data = os.read(server.stdout.fileno(), 32)
        if not data or len(line) + len(data) > 32:
            raise RuntimeError("invalid cache startup output")
        line.extend(data)
    addr = line.decode("ascii").strip()
    assert re.fullmatch(r"127\.0\.0\.1:[1-9][0-9]{0,4}", addr), addr
    return addr


def run(root, binary):
    workspace = root / "fixture"
    workspace.mkdir()
    for name in ("BUILD.bazel", "bundle.bzl"):
        shutil.copyfile(HERE / name, workspace / name)
    (workspace / "WORKSPACE").write_text('workspace(name = "bundle_fixture")\n')
    for name in sorted(APPS | {"shared"}):
        (workspace / (name + ".js")).write_text(f"// {name} version one\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith("FORGE_")}
    servers = {}
    with ExitStack() as stack:
        def start(name, shards=(), *, port="0"):
            store = root / name
            if port == "0":
                store.mkdir()
            else:
                assert store.is_dir(), store
            server_env = env
            if shards:
                command = [binary, "cluster", store, port, *shards]
                if args.rolling_restart:
                    server_env = dict(env, FORGE_MIRROR_ACKS="2")
            else:
                command = [binary, store, port]
            server = subprocess.Popen(command, cwd=root, env=server_env, stdout=subprocess.PIPE)
            stack.callback(stop, server)
            servers[name] = server
            return address(server)

        if args.cluster or args.rolling_restart:
            ports = [start(f"owner-{i}").split(":")[1] for i in range(6)]
            addr = start("actions", [",".join(ports[:3]), ",".join(ports[3:])])
        else:
            addr = start("store")

        build(root, addr, "cold", {app + ".bundle" for app in APPS})
        build(root, addr, "warm", set())
        build(root, addr, "extended", {app + ".sources" for app in APPS}, True)
        build(root, addr, "extended-warm", set(), True)
        (workspace / "admin.js").write_text("// admin v2\n")
        build(root, addr, "leaf", {"admin.bundle", "admin.sources"}, True)
        (workspace / "shared.js").write_text("// shared changed\n")
        build(root, addr, "shared", SHARED_OUTPUTS, True)
        assert all(server.poll() is None for server in servers.values())

        if args.rolling_restart:
            offline = {"owner-0": ports[0], "owner-3": ports[3]}
            for name in offline:
                stop(servers[name])
            build(root, addr, "degraded-warm", set(), True)

            edited_shared = b"// shared offline edit\n"
            # A fresh two-shard layout routes bundles by the parity of the first digest byte.
            assert {
                sha256(edited_shared + (workspace / f"{app}.js").read_bytes()).digest()[0] % 2
                for app in ("admin", "shop")
            } == {0, 1}
            (workspace / "shared.js").write_bytes(edited_shared)
            build(root, addr, "degraded-edit", SHARED_OUTPUTS, True)
            build(root, addr, "degraded-edited-warm", set(), True)

            for name, port in offline.items():
                restarted = start(name, port=port)
                assert restarted == f"127.0.0.1:{port}", (name, restarted, port)
            build(root, addr, "restarted-warm", set(), True)
            assert all(server.poll() is None for server in servers.values())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--jobs", type=int, choices=[1, 3], default=3)
    parser.add_argument("--cluster", action="store_true", help="use two shards with three owners each")
    parser.add_argument(
        "--rolling-restart", action="store_true",
        help="use two write acknowledgements and check builds during and after one mirror outage per shard",
    )
    args = parser.parse_args()
    if not __debug__:
        parser.error("Python assertions must be enabled")
    with tempfile.TemporaryDirectory(prefix="forge-bundle-") as tmp:
        run(Path(tmp).resolve(), args.binary.resolve(strict=True))
