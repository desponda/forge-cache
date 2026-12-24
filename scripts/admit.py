"""Pair two Forge service builds on Linux. Write one JSON line per verified trial.

Run npm ci --ignore-scripts at the repository root, then
python3 scripts/admit.py BASELINE_BINARY CANDIDATE_BINARY > ../admissions.jsonl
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
    if result["requestHash"] != TRACE or result["blobs"] != 2320:
        raise ValueError("Unexpected fixture")
    return result


def main():
    parser = argparse.ArgumentParser(description="Compare two trusted Forge service binaries")
    parser.add_argument("baseline", type=executable)
    parser.add_argument("candidate", type=executable)
    args = parser.parse_args()
    if not Path("/proc/self/stat").is_file():
        parser.error("Linux procfs is required")
    binaries = vars(args)

    def hashes():
        return {name: checksum(path) for name, path in {**binaries, "client": CLIENT}.items()}

    files = hashes()
    for pair in range(1, 7):
        order = "1,16" if pair % 2 else "16,1"
        for name in (binaries if pair % 2 else reversed(binaries)):
            with tempfile.TemporaryDirectory(prefix="forge-admit-") as folder:
                row = run(binaries[name], folder, order)
                verified = run(binaries[name], folder, "0")
                if files != hashes():
                    raise ValueError("Benchmark inputs changed")
                print(json.dumps(dict(version=1, round=pair, name=name, files=files, cap=CAP,
                                      reopenedVerified=verified["blobs"], **row)), flush=True)


if __name__ == "__main__":
    main()
