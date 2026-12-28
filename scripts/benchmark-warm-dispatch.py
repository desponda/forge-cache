"""Session supervision and evidence checks for the fixed Linux trial."""
import itertools
import json
import math
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time


def session_members(session):
    for path in Path("/proc").glob("[0-9]*/stat"):
        try:
            fields = path.read_text(errors="replace").rsplit(")", 1)[1].split()
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        if int(fields[3]) == session and fields[0] != "Z":
            yield int(path.parent.name)


class UnreapedSession(RuntimeError):
    pass


def stop_session(child, first):
    stages = ((signal.SIGTERM, 42), (signal.SIGKILL, 3))
    for sig, grace in stages if first == signal.SIGTERM else stages[1:]:
        deadline = time.monotonic() + grace
        while True:
            child.poll()
            members = list(session_members(child.pid))
            if not members:
                return
            for pid in members:
                try:
                    fd = os.pidfd_open(pid)
                    try:
                        if os.getsid(pid) == child.pid:
                            signal.pidfd_send_signal(fd, sig)
                    finally:
                        os.close(fd)
                except ProcessLookupError:
                    pass
            if sig != signal.SIGKILL:
                # Give the wrapper its full cleanup window before escalating.
                while time.monotonic() < deadline and list(session_members(child.pid)):
                    time.sleep(0.2)
                break
            if time.monotonic() >= deadline:
                break
            time.sleep(0.2)
    if list(session_members(child.pid)):
        raise UnreapedSession("session still has live processes")


def run(scratch, watched, seconds, command):
    interrupted = False

    def interrupt(_sig, _frame):
        nonlocal interrupted
        interrupted = True

    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, interrupt)

    def allocated(path):
        return int(subprocess.check_output(["du", "-sk", "--", path]).split()[0])

    static_kib = 0 if scratch == watched else allocated(scratch) - allocated(watched)

    def room():
        return static_kib + allocated(watched) <= 6 * 1024**2 and shutil.disk_usage(scratch).free >= 3 * 1024**3

    if not room():
        raise RuntimeError("scratch sample or free-space reserve failed before launch")
    if interrupted:
        raise RuntimeError("interrupted before launch")
    deadline = time.monotonic() + seconds
    child = subprocess.Popen(command, start_new_session=True)
    reason = None
    stopping = False
    try:
        while child.poll() is None:
            if interrupted or time.monotonic() >= deadline or not room():
                reason = "interrupted, stage deadline, or sampled scratch limit"
                break
            time.sleep(1)
        if reason or list(session_members(child.pid)):
            stopping = True
            stop_session(child, signal.SIGTERM)
            raise RuntimeError(reason or "command left live processes")
        if child.returncode or not room():
            raise RuntimeError(f"command failed with status {child.returncode}, or final scratch check failed")
    finally:
        if not stopping and (child.poll() is None or list(session_members(child.pid))):
            stop_session(child, signal.SIGTERM)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def uint(value):
    return type(value) is int and 0 <= value <= 2**64 - 1


def positive_number(value):
    return (type(value) is float and math.isfinite(value) and value > 0 or
            uint(value) and value > 0)


def same_value(value, expected):
    if type(value) is not type(expected):
        return False
    if isinstance(expected, list):
        return len(value) == len(expected) and all(
            same_value(a, b) for a, b in zip(value, expected))
    return value == expected


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON member")
        result[key] = value
    return result


def reject_constant(_value):
    raise ValueError("nonfinite JSON constant")


def evidence(path, prior_header):
    with open(path) as source:
        header, *rows = (json.loads(line, object_pairs_hook=unique_object,
                                    parse_constant=reject_constant) for line in source)
    require(type(header) is dict, "invalid header object")
    need = {
        "workload": "forge-router-hot-v1", "pairs": 2, "object_bytes": 131072,
        "keys": 8, "lanes": [4, 16], "client_workers": 2, "calls_per_lane": 128,
        "batch_items": 4, "range_bytes": 4096, "range_offsets": [31, 65520, 126976],
    }
    require(all(same_value(header.get(k), v) for k, v in need.items()), "unexpected workload header")
    ports = [header[k] for k in ("off_port", "on_port")]
    require(all(uint(port) and 0 < port <= 65535 for port in ports) and
            ports[0] != ports[1] and header["on_metrics_port"] is None, "invalid fixture ports")
    corpus = header.get("corpus_sha256", "")
    require(type(corpus) is str and len(corpus) == 64 and all(c in "0123456789abcdef" for c in corpus), "bad corpus hash")
    header_file = Path(prior_header)
    if header_file.exists():
        require(json.loads(header_file.read_text()) == header, "workload or corpus differs between trials")
    sizes = {"bytestream_full": 131072, "bytestream_range": 4096, "cas_batch": 524288}
    grid = set(itertools.product((1, 2), (4, 16), sizes, ("off", "on")))
    for row in rows:
        require(type(row) is dict and all(uint(row[k]) for k in (
            "pair", "clients", "calls", "verified_calls", "capacity_refusals",
            "failed_calls", "integrity_failures", "verified_bytes")) and
            type(row["scenario"]) is str and type(row["ram"]) is str, "invalid cell field types")
        errors = row["rpc_errors_by_code"]
        require(type(errors) is dict and all(uint(v) for v in errors.values()), "invalid RPC counts")
        require(row["on_router_ram_hits"] is None, "unexpected frontend metrics")
        key = tuple(row[k] for k in ("pair", "clients", "scenario", "ram"))
        require(key in grid, "duplicate or unexpected cell")
        grid.remove(key)
        pair, clients, scenario, ram = key
        calls, verified, refused = (row[k] for k in ("calls", "verified_calls", "capacity_refusals"))
        require(row["workload"] == need["workload"] and row["valid_measurement"] is True
                and calls == clients * 128 and 0 < verified <= calls and refused == calls - verified
                and row["failed_calls"] == refused and row["integrity_failures"] == 0
                and row["complete"] is (refused == 0)
                and errors == ({"8": refused} if refused else {})
                and row["verified_bytes"] == verified * sizes[scenario], "inconsistent cell accounting")
        p50, p95, p99 = (row[k] for k in ("p50_ns", "p95_ns", "p99_ns"))
        seconds, goodput = row["elapsed_seconds"], row["verified_mib_per_s"]
        require(all(uint(v) and v > 0 for v in (p50, p95, p99)) and p50 <= p95 <= p99 and
                positive_number(seconds) and positive_number(goodput) and
                math.isclose(goodput, row["verified_bytes"] / 1048576 / seconds),
                "invalid latency or goodput")
        if ram == "on":
            require(verified == calls, "incomplete RAM-on row")
        for stage in ("owner_timed", "owner_warmup"):
            counts = row[stage]
            require(type(counts) is dict and all(uint(v) for v in counts.values()) and
                    set(counts) == {"origin", "joined", "batch_ok", "batch_error"} and
                    counts["batch_error"] == 0, "invalid owner counters")
            if stage == "owner_timed":
                stream = verified if ram == "off" and scenario != "cas_batch" else 0
                batch = verified if ram == "off" and scenario == "cas_batch" else 0
            else:
                first_warm = pair == 1 and clients == 4 and scenario == "bytestream_full"
                stream = 16 if ram == "off" or first_warm else 0
                batch = int(ram == "off")
            require(counts["origin"] + counts["joined"] == stream and counts["batch_ok"] == batch,
                    "owner traffic differs from expected")
    require(not grid, "incomplete cell matrix")
    if not header_file.exists():
        header_file.write_text(json.dumps(header))


if __name__ == "__main__":
    mode, *args = sys.argv[1:]
    try:
        if mode == "run":
            run(args[0], args[1], int(args[2]), args[3:])
        elif mode == "evidence":
            evidence(*args)
        else:
            raise ValueError("unknown trial mode")
    except UnreapedSession as error:
        print(f"Warm dispatch trial: {error}", file=sys.stderr)
        sys.exit(75)
    except (KeyError, ValueError, RuntimeError, OSError) as error:
        sys.exit(f"Warm dispatch trial: {error}")
