"""Verify remote action reuse on Linux with Bazel 7.6.1 on PATH."""
import argparse
from contextlib import ExitStack
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import select
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
APPS = {"admin", "shop", "isolated"}
SHARED_OUTPUTS = {"admin.bundle", "shop.bundle", "admin.sources", "shop.sources"}
READ_COUNTERS = (
    b'forge_cache_bytestream_reads_total{role="origin"}',
    b'forge_cache_batch_read_blobs_items_total{outcome="hit"}',
    b"forge_cache_batch_read_blobs_verified_bytes_total",
)
REPAIR_TIMEOUT = 15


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


def bundle_bytes(workspace, app):
    shared = b"" if app == "isolated" else (workspace / "shared.js").read_bytes()
    return shared + (workspace / f"{app}.js").read_bytes()


def build(root, addr, phase, misses, index=False):
    workspace = root / "fixture"
    log = root / (phase + ".json")
    output_base = root / phase
    assert not output_base.exists(), output_base
    command = [
        "bazel", "--ignore_all_rc_files", "--batch",
        f"--output_user_root={root / 'user'}", f"--output_base={output_base}",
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
    out = (workspace / "bazel-bin").resolve()
    base = output_base.resolve()
    assert out == base or base in out.parents, (phase, "outside the current output base", out)
    for app in APPS:
        data = bundle_bytes(workspace, app)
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


def address(server, inventory=False):
    # A partial line must not turn a startup timeout into a blocking readline.
    deadline = time.monotonic() + 10
    line = bytearray()
    limit = 64 if inventory else 32
    while not line.endswith(b"\n"):
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([server.stdout], [], [], remaining)[0]:
            raise TimeoutError("cache failed to start")
        data = os.read(server.stdout.fileno(), limit)
        if not data or len(line) + len(data) > limit:
            raise RuntimeError("invalid cache startup output")
        line.extend(data)
    addr = line.decode("ascii").strip()
    endpoint = r"(127\.0\.0\.1:[1-9][0-9]{0,4})"
    pattern = f"{endpoint} inventory={endpoint}" if inventory else endpoint
    match = re.fullmatch(pattern, addr)
    assert match, addr
    return match[1], match[2] if inventory else None


def dashboard_get(dashboard, path, timeout=5):
    host, port = dashboard.split(":")
    assert host == "127.0.0.1", dashboard
    conn = HTTPConnection(host, int(port), timeout=timeout)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        limit = 64 * 1024
        body = response.read(limit + 1)
        assert len(body) <= limit, (dashboard, path)
        return response.status, body
    finally:
        conn.close()


def read_counters(dashboards):
    counters = {}
    for dashboard in dashboards:
        status, metrics = dashboard_get(dashboard, "/metrics")
        assert status == 200, (dashboard, status)
        values = []
        for counter in READ_COUNTERS:
            matches = re.findall(rb"^" + re.escape(counter) + rb" (\d+)$", metrics, re.MULTILINE)
            assert len(matches) == 1, (dashboard, counter, matches)
            values.append(int(matches[0]))
        counters[dashboard] = values
    return counters


def verify_replay_reads(before, after, moved_sizes):
    deltas = []
    for dashboard, start in before.items():
        end = after[dashboard]
        delta = [new - old for old, new in zip(start, end)]
        assert min(delta) >= 0, ("read counters regressed", dashboard, start, end)
        deltas.append(delta)
    origins, batch_hits, batch_bytes = map(sum, zip(*deltas))
    # The router first reads both moved bundles via ByteStream to check the
    # action results. The subsequent downloads may use either CAS read method.
    minimum_batch_downloads = max(0, 2 * len(moved_sizes) - origins)
    assert (
        origins >= len(moved_sizes)
        and batch_hits >= minimum_batch_downloads
        and batch_bytes >= sum(sorted(moved_sizes)[:minimum_batch_downloads])
    ), ("growth-degraded-warm", origins, batch_hits, batch_bytes)
    print(f"growth-degraded-warm: {origins} ByteStream origin attempts, "
          f"{batch_hits} batch hits and {batch_bytes} verified batch bytes on the new shard", flush=True)


def read_inventory(dashboard, deadline):
    cas = {}
    path = "/api/inventory"
    snapshot = None
    cursors = set()
    # The synthetic owner holds a small corpus. Follow the server's bounded
    # pages, keeping all observations in one revision.
    for _ in range(8):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        status, body = dashboard_get(dashboard, path, timeout=min(5, remaining))
        if status == 503 or (status == 410 and cursors):
            return None
        assert status == 200, (dashboard, path, status)
        page = json.loads(body)
        if snapshot is None:
            snapshot = page["snapshot"]
        assert isinstance(snapshot, str) and page["snapshot"] == snapshot, ("inventory snapshot changed", dashboard)
        for item in page["items"]:
            if item["kind"] == "cas":
                digest = item["hash"]
                assert digest not in cas, ("duplicate inventory digest", dashboard, digest)
                cas[digest] = item["sizeBytes"]
        cursor = page["nextCursor"]
        if cursor is None:
            return cas
        assert isinstance(cursor, str) and cursor and cursor not in cursors, ("invalid inventory cursor", dashboard)
        cursors.add(cursor)
        path = "/api/inventory?" + urlencode({"cursor": cursor})
    raise AssertionError(("inventory exceeded eight pages", dashboard))


def wait_for_repair(dashboard, expected):
    deadline = time.monotonic() + REPAIR_TIMEOUT
    missing = set(expected)
    while time.monotonic() < deadline:
        cas = read_inventory(dashboard, deadline)
        if cas is not None and time.monotonic() < deadline:
            missing = set()
            for name, (digest, size) in expected.items():
                if digest not in cas:
                    missing.add(name)
                    continue
                assert cas[digest] == size, ("repair inventory", name, "wrong size", cas[digest], size)
            if not missing:
                print("restarted owner has both edited CAS digests and sizes", flush=True)
                return
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(0.1, remaining))
    raise AssertionError(("repair inventory deadline", dashboard, "missing edited outputs", sorted(missing)))


def require_running(servers, expected):
    assert set(servers) == expected, ("wrong active services", set(servers), expected)
    exited = {name: status for name, server in servers.items() if (status := server.poll()) is not None}
    assert not exited, ("services exited", exited)


def weighted_growth(root, binary, env, start, shutdown, servers):
    owners = [f"owner-{i}" for i in range(9)]
    original_ports = [start(name)[0].split(":")[1] for name in owners[:6]]
    shards = [",".join(original_ports[:3]), ",".join(original_ports[3:])]
    router, _ = start("actions", shards)
    router_port = router.split(":")[1]
    outputs = {f"{app}.{suffix}" for app in APPS for suffix in ("bundle", "sources")}
    fixture = root / "fixture"
    bundles = [bundle_bytes(fixture, app) for app in APPS]
    seeded = {
        sha256(data).hexdigest()
        for bundle in bundles
        for data in (bundle, f"{len(bundle)}\n".encode())
    }
    build(root, router, "growth-cold", outputs, True)
    build(root, router, "growth-warm", set(), True)

    def maintenance(*command):
        return subprocess.run([binary, *command], cwd=root, env=env, check=True,
                              stdout=subprocess.PIPE, text=True, timeout=30).stdout.strip()

    with ExitStack() as sockets:
        # Reserve three owner ports and two dashboard ports while the old listeners are up.
        reserved = []
        for _ in range(5):
            listener = sockets.enter_context(socket.socket())
            listener.bind(("127.0.0.1", 0))
            reserved.append(str(listener.getsockname()[1]))
        added_ports = reserved[:3]
        inventory_ports = dict(zip(owners[7:], reserved[3:]))
        for name in owners[6:]:
            (root / name).mkdir(mode=0o700)
        require_running(servers, set(owners[:6]) | {"actions"})
        shutdown("actions")
        for name in owners[:6]:
            shutdown(name)
        require_running(servers, set())
        shards.append(",".join(added_ports))
        actions = root / "actions"
        result = maintenance("grow", actions, "2", shards[-1], *(root / name for name in owners))
        print(result, flush=True)
        moved = re.search(r"\bmoved_objects=(\d+)\b", result)
        assert moved and int(moved[1]) >= 2, result
        expected_layout = ["generation=2"] + [
            f"group={i} ports={triple} weight={weight} buckets={16384 * weight}"
            for i, (triple, weight) in enumerate(zip(shards, (1, 1, 2)))
        ]
        layout = maintenance("inspect-cluster", actions).splitlines()
        assert layout == expected_layout, (layout, expected_layout)

    dashboards = []
    for name, port in zip(owners, original_ports + added_ports):
        inventory_port = inventory_ports.get(name)
        endpoint, dashboard = start(name, port=port, inventory_port=inventory_port)
        assert endpoint == f"127.0.0.1:{port}", (name, endpoint, port)
        if inventory_port is not None:
            assert dashboard == f"127.0.0.1:{inventory_port}", (name, dashboard, inventory_port)
            dashboards.append(dashboard)
    endpoint, _ = start("actions", shards, port=router_port, two_acks=True)
    assert endpoint == router, (endpoint, router)

    # No degraded writes have happened yet, so repair contributes no reads.
    offline = owners[6]
    expanded = set(owners) | {"actions"}
    require_running(servers, expanded)
    shutdown(offline)
    survivors = expanded - {offline}
    require_running(servers, survivors)
    before = read_counters(dashboards)
    build(root, router, "growth-degraded-warm", set(), True)
    require_running(servers, survivors)
    moved_sizes = [len(bundle_bytes(fixture, app)) for app in ("admin", "isolated")]
    verify_replay_reads(before, read_counters(dashboards), moved_sizes)

    # The new bundle and byte count both map to the incoming shard.
    (fixture / "admin.js").write_text("// admin edited during outage\n")
    edited_bundle = bundle_bytes(fixture, "admin")
    edited = {"admin.bundle": edited_bundle, "admin.sources": f"{len(edited_bundle)}\n".encode()}
    expected = {name: (sha256(data).hexdigest(), len(data)) for name, data in edited.items()}
    new_digests = {digest for digest, _ in expected.values()}
    assert len(new_digests) == len(expected) and not new_digests & seeded, "edited outputs must be new CAS entries"
    build(root, router, "growth-degraded-edit", {"admin.bundle", "admin.sources"}, True)
    build(root, router, "growth-degraded-edited-warm", set(), True)
    require_running(servers, survivors)
    endpoint, dashboard = start(offline, port=added_ports[0], inventory_port="0")
    assert endpoint == f"127.0.0.1:{added_ports[0]}", endpoint
    require_running(servers, expanded)
    # No new Bazel call can trigger work after the owner restarts. This read
    # goes directly to the restarted owner's local inventory.
    wait_for_repair(dashboard, expected)
    build(root, router, "growth-restarted-warm", set(), True)
    require_running(servers, expanded)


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
        def shutdown(name):
            if name in servers:
                stop(servers[name])
                del servers[name]

        def start(name, shards=(), *, port="0", inventory_port=None, two_acks=False):
            assert name not in servers, name
            store = root / name
            if port == "0":
                store.mkdir()
            else:
                assert store.is_dir(), store
            server_env = env
            if shards:
                command = [binary, "cluster", store, port, *shards]
                if two_acks:
                    server_env = dict(env, FORGE_MIRROR_ACKS="2")
            else:
                command = [binary, store, port]
                if inventory_port is not None:
                    server_env = dict(env, FORGE_INVENTORY_PORT=inventory_port)
            server = subprocess.Popen(command, cwd=root, env=server_env, stdout=subprocess.PIPE)
            servers[name] = server
            stack.callback(shutdown, name)
            return address(server, inventory_port is not None)

        if args.weighted_growth:
            weighted_growth(root, binary, env, start, shutdown, servers)
            return

        if args.cluster or args.rolling_restart:
            ports = [start(f"owner-{i}")[0].split(":")[1] for i in range(6)]
            addr, _ = start(
                "actions", [",".join(ports[:3]), ",".join(ports[3:])], two_acks=args.rolling_restart,
            )
        else:
            addr, _ = start("store")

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
                shutdown(name)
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
                restarted, _ = start(name, port=port)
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
    parser.add_argument(
        "--weighted-growth", action="store_true",
        help="append a weight-two shard offline, then replay builds during an owner restart",
    )
    args = parser.parse_args()
    if not __debug__:
        parser.error("Python assertions must be enabled")
    if args.weighted_growth and args.rolling_restart:
        parser.error("--weighted-growth includes its own mirror restart")
    with tempfile.TemporaryDirectory(prefix="forge-bundle-") as tmp:
        run(Path(tmp).resolve(), args.binary.resolve(strict=True))
