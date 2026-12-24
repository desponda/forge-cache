"""Pair two Forge service builds on Linux. Write one JSON line per verified trial.

Run npm ci --ignore-scripts at the repository root, then
python3 scripts/admit.py BASELINE_BINARY CANDIDATE_BINARY > ../admissions.jsonl
Add --concurrent for singleton uploads at 1, 4 and 8 lanes.
Use absolute TMPDIR to select the filesystem. Requires Linux procfs and Node 24.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import select
import signal
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
CLIENT = ROOT / "tools/admit.mjs"
CAP = 192 << 20
TRACE = "a252dbcafadcecf3482c55d833f74cf97ce5ca0e4aa0d4f94f1b2a41e7b2ee25"
QUEUE_TRACE = "5d3c2ddc7b491b45cc08232152215440a97a97cd1c420628db0deedf6ef99539"


def executable(value):
    path = Path(value).resolve()
    if not path.is_file() or not os.access(path, os.X_OK):
        raise argparse.ArgumentTypeError(f"Expected executable Forge service: {value}")
    return path


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def listen_port(stream):
    deadline = time.monotonic() + 10
    line = b""
    while len(line) < 128:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([stream], [], [], remaining)[0]:
            raise TimeoutError("Forge server startup")
        chunk = os.read(stream.fileno(), 128)
        if not chunk:
            break
        line += chunk
        if b"\n" in line:
            match = re.fullmatch(rb"127\.0\.0\.1:([1-9][0-9]{0,4})", line.split(b"\n", 1)[0])
            if match and int(match[1]) <= 65535:
                return match[1].decode("ascii")
            break
    raise RuntimeError("Expected a loopback listener")


def run(binary, folder, order):
    env = dict(os.environ, FORGE_MAX_BYTES=str(CAP), FORGE_MAX_OBJECTS="65536",
               FORGE_MAX_PARTS="262144", TMPDIR=folder)
    with subprocess.Popen([binary, folder, "0"], cwd=folder, env=env,
                          stdout=subprocess.PIPE) as server:
        try:
            port = listen_port(server.stdout)
            args = ["node", CLIENT, port, str(server.pid), str(os.sysconf("SC_CLK_TCK")), order]
            result = json.loads(subprocess.check_output(args, cwd=folder, env=env, timeout=120))
            if server.poll() is not None:
                raise RuntimeError("Server exited during trial")
        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=5)
                raise
        if server.returncode not in (0, -signal.SIGTERM):
            raise RuntimeError(f"Unexpected server exit {server.returncode}")
    trace, count = (QUEUE_TRACE, 576) if order.startswith("lanes=") else (TRACE, 2320)
    if result["requestHash"] != trace or result["blobs"] != count:
        raise ValueError("Unexpected fixture")
    return result


def main():
    parser = argparse.ArgumentParser(description="Compare two trusted Forge service binaries")
    parser.add_argument("baseline", type=executable)
    parser.add_argument("candidate", type=executable)
    parser.add_argument("--concurrent", action="store_true", help="Replay 1, 4 and 8 singleton upload lanes")
    args = parser.parse_args()
    if not Path("/proc/self/stat").is_file():
        parser.error("Linux procfs is required")
    binaries = dict(baseline=args.baseline, candidate=args.candidate)

    def hashes():
        return {name: checksum(path) for name, path in {**binaries, "client": CLIENT}.items()}

    files = hashes()
    widths = [1, 4, 8]
    for pair in range(1, 7):
        orders = [f"lanes={n}" for n in widths] if args.concurrent else ["1,16" if pair % 2 else "16,1"]
        for order in orders:
            for name in (binaries if pair % 2 else reversed(binaries)):
                with tempfile.TemporaryDirectory(prefix="forge-admit-") as folder:
                    row = run(binaries[name], folder, order)
                    verified = run(binaries[name], folder, "lanes=0" if args.concurrent else "0")
                    if files != hashes():
                        raise ValueError("Benchmark inputs changed")
                    print(json.dumps(dict(version=2 if args.concurrent else 1, round=pair, name=name, files=files, cap=CAP,
                                          reopenedVerified=verified["blobs"], **row)), flush=True)
        widths = widths[1:] + widths[:1]


if __name__ == "__main__":
    main()
