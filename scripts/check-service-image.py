#!/usr/bin/env python3
"""Offline runtime smoke check for a locally built Forge service image."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import subprocess
import sys
import time
from unittest import mock


class CheckFailure(RuntimeError):
    pass


DEFAULT_STOP_TIMEOUT = 45
DOCKER_COMMAND_TIMEOUT = 30
ROOT_WRITE_PROBE = "/.forge-image-smoke-rootfs-probe"
VOLUME_LABEL = "org.forge-cache.image-smoke"


def docker(
    args: list[str], *, capture: bool = True, check: bool = True,
    timeout: float = DOCKER_COMMAND_TIMEOUT,
) -> str:
    try:
        result = subprocess.run(
            ["docker", *args], text=True, stdout=subprocess.PIPE if capture else None,
            stderr=subprocess.PIPE if capture else None, check=False, timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        raise CheckFailure(f"docker {' '.join(args)} exceeded {timeout:g}s") from exc
    if check and result.returncode:
        detail = (result.stderr or "").strip() if capture else ""
        raise CheckFailure(f"docker {' '.join(args)} failed ({result.returncode}): {detail}")
    return result.stdout.strip() if capture else ""


def inspect_local_image(image: str) -> tuple[str, dict]:
    raw = docker(["image", "inspect", image])
    try:
        record = json.loads(raw)[0]
    except (ValueError, IndexError, KeyError, TypeError) as exc:
        raise CheckFailure(f"could not inspect local image {image!r}") from exc
    config = record.get("Config") or {}
    image_id = record.get("Id")
    if config.get("Entrypoint") or config.get("Cmd") != ["forge-service", "/data", "9092"]:
        raise CheckFailure("image command does not match deploy/Dockerfile")
    user = config.get("User", "")
    if not user or not image_id:
        raise CheckFailure("image does not declare its runtime user")
    return image_id, config


def wait_ready(container: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    last_error = "service has not started"
    while time.monotonic() < deadline:
        remaining = max(0.01, deadline - time.monotonic())
        state = json.loads(docker(["inspect", container], timeout=remaining))[0]["State"]
        if not state.get("Running"):
            raise CheckFailure(f"service exited during startup: {state}")
        try:
            result = subprocess.run(
                ["docker", "exec", container, "forge-service", "check"],
                text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
                timeout=min(3, max(0.1, deadline - time.monotonic())),
            )
        except subprocess.TimeoutExpired:
            last_error = "readiness command timed out"
            continue
        if result.returncode == 0:
            return
        last_error = (result.stderr or result.stdout or "readiness check failed").strip()
        time.sleep(0.2)
    raise CheckFailure(f"service did not become ready in {timeout:g}s: {last_error}")


def check_runtime(
    image: str, startup_timeout: float = 20, stop_timeout: int = DEFAULT_STOP_TIMEOUT,
) -> None:
    if shutil.which("docker") is None:
        raise CheckFailure("Docker CLI is not installed")
    image_id, _ = inspect_local_image(image)
    suffix = f"{os.getpid()}-{secrets.token_hex(4)}"
    container = f"forge-image-smoke-{suffix}"
    volume = f"forge-image-smoke-{suffix}"
    volume_created = False
    container_id = ""
    volume_owner = secrets.token_hex(16)
    try:
        docker([
            "volume", "create", "--label",
            f"{VOLUME_LABEL}={volume_owner}", volume,
        ])
        labels = json.loads(docker(["volume", "inspect", volume]))[0].get("Labels") or {}
        if labels.get(VOLUME_LABEL) != volume_owner:
            raise CheckFailure(f"refusing to use unowned volume {volume!r}")
        volume_created = True
        container_id = docker([
            "create", "--name", container, "--label", f"{VOLUME_LABEL}={volume_owner}",
            "--pull=never", "--read-only",
            "--network=none", f"--stop-timeout={stop_timeout}",
            "--mount", f"type=volume,source={volume},target=/data",
            image_id,
        ])
        if not container_id:
            raise CheckFailure("docker create returned no immutable container ID")
        docker(["start", container_id])
        wait_ready(container_id, startup_timeout)

        record = json.loads(docker(["inspect", container_id]))[0]
        host_config = record.get("HostConfig") or {}
        if host_config.get("ReadonlyRootfs") is not True:
            raise CheckFailure("container inspect does not report a read-only root filesystem")
        if host_config.get("NetworkMode") != "none":
            raise CheckFailure("container inspect does not report network mode none")

        uid = docker(["exec", container_id, "id", "-u"])
        if not uid.isdigit() or int(uid) == 0:
            raise CheckFailure(f"service is running as uid {uid!r}, expected nonroot")

        try:
            probe = subprocess.run(
                ["docker", "exec", "--user", "0", container_id, "sh", "-c", f"touch {ROOT_WRITE_PROBE}"],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False, timeout=5,
            )
        except subprocess.TimeoutExpired as exc:
            raise CheckFailure("read-only rootfs write probe timed out") from exc
        if probe.returncode == 0:
            raise CheckFailure("container root filesystem accepted a write")
        error = (probe.stderr or b"").decode(errors="replace").casefold()
        if "read-only file system" not in error and "read-only filesystem" not in error:
            raise CheckFailure(f"rootfs write failed for an unexpected reason: {error.strip()!r}")

        marker = f"image-smoke-{secrets.token_hex(16)}"
        docker([
            "exec", container_id, "sh", "-c",
            "printf '%s' \"$1\" > /data/.forge-image-smoke", "sh", marker,
        ])
        docker(["restart", "--time", str(stop_timeout), container_id], timeout=stop_timeout + 5)
        wait_ready(container_id, startup_timeout)
        actual = docker(["exec", container_id, "cat", "/data/.forge-image-smoke"])
        if actual != marker:
            raise CheckFailure("named volume marker did not survive the container restart")
        started = time.monotonic()
        docker(["stop", "--time", str(stop_timeout), container_id], timeout=stop_timeout + 5)
        elapsed = time.monotonic() - started
        state = json.loads(docker(["inspect", container_id]))[0]["State"]
        if state.get("Running") or state.get("OOMKilled") or state.get("ExitCode") != 0:
            raise CheckFailure(f"container did not stop cleanly: {state}")
        if elapsed >= stop_timeout:
            raise CheckFailure(f"container required the full stop timeout ({elapsed:.2f}s)")
        print(f"PASS: local image {image_id[:19]} ran nonroot with read-only rootfs")
        print("PASS: network-isolated loopback service and named volume marker survived restart")
        print(f"PASS: docker stop returned before timeout ({elapsed:.2f}s)")
        print("NOTE: this checks bounded process exit; it does not prove in-flight RPC draining")
    finally:
        if container_id:
            docker(["rm", "--force", container_id], check=False, timeout=10)
        if volume_created:
            try:
                labels = json.loads(docker(["volume", "inspect", volume]))[0].get("Labels") or {}
                if labels.get(VOLUME_LABEL) == volume_owner:
                    docker(["volume", "rm", volume], check=False, timeout=10)
                else:
                    print(f"cleanup skipped unowned or relabeled volume {volume!r}", file=sys.stderr)
            except (CheckFailure, ValueError, IndexError, TypeError) as exc:
                print(f"cleanup could not verify volume ownership for {volume!r}: {exc}", file=sys.stderr)


def _runtime_docker_fixture(
    *, relabel_before_cleanup: bool = False, readonly_rootfs: bool = True,
    network_mode: str = "none",
):
    container_id = "c" * 64
    volume_label = ""
    volume_inspects = 0
    calls = []
    marker = ""

    def fake_docker(args, **kwargs):
        nonlocal volume_label, volume_inspects, marker
        calls.append((args, kwargs))
        if args[:2] == ["volume", "create"]:
            volume_label = args[3].split("=", 1)[1]
            return args[-1]
        if args[:2] == ["volume", "inspect"]:
            volume_inspects += 1
            label = "changed" if relabel_before_cleanup and volume_inspects > 1 else volume_label
            return json.dumps([{"Labels": {VOLUME_LABEL: label}}])
        if args[0] == "create":
            return container_id
        if args[0] == "inspect":
            return json.dumps([{
                "State": {"Running": False, "OOMKilled": False, "ExitCode": 0},
                "HostConfig": {
                    "ReadonlyRootfs": readonly_rootfs, "NetworkMode": network_mode,
                },
            }])
        if args[0:2] == ["exec", container_id] and any("printf" in str(arg) for arg in args):
            marker = args[-1]
            return ""
        if args[0:2] == ["exec", container_id] and args[-2:] == ["-u", "0"]:
            return "0"
        if args[0:2] == ["exec", container_id] and args[-2:] == ["id", "-u"]:
            return "1000"
        if args[0:2] == ["exec", container_id] and args[-2:] == ["cat", "/data/.forge-image-smoke"]:
            return marker
        return ""

    return container_id, calls, fake_docker


def self_test() -> None:
    image = {"Id": "sha256:" + "a" * 64, "Config": {"Cmd": ["forge-service", "/data", "9092"], "User": "1000:1000"}}
    with mock.patch(__name__ + ".docker", return_value=json.dumps([image])):
        image_id, config = inspect_local_image("local-tag")
        assert image_id == image["Id"] and config["User"] == "1000:1000"
    wrapped = {**image, "Config": {**image["Config"], "Entrypoint": ["sh", "-c"]}}
    with mock.patch(__name__ + ".docker", return_value=json.dumps([wrapped])):
        try:
            inspect_local_image("wrapped")
        except CheckFailure as exc:
            assert "does not match" in str(exc)
        else:
            raise AssertionError("entrypoint wrapper must fail closed")
    wrong = {"Id": "sha256:" + "b" * 64, "Config": {"Cmd": ["sh"], "User": "1000"}}
    with mock.patch(__name__ + ".docker", return_value=json.dumps([wrong])):
        try:
            inspect_local_image("wrong-image")
        except CheckFailure as exc:
            assert "does not match" in str(exc)
        else:
            raise AssertionError("mismatched image command must fail closed")
    with mock.patch(__name__ + ".docker", side_effect=CheckFailure("image is not local")):
        try:
            inspect_local_image("not-present")
        except CheckFailure:
            pass
        else:
            raise AssertionError("unavailable local image must fail closed")
    with mock.patch(__name__ + ".shutil.which", return_value=None):
        try:
            check_runtime("local-tag")
        except CheckFailure as exc:
            assert str(exc) == "Docker CLI is not installed"
        else:
            raise AssertionError("missing Docker CLI must fail closed")

    with mock.patch(__name__ + ".subprocess.run", side_effect=subprocess.TimeoutExpired(["docker"], 1)):
        try:
            docker(["inspect", "container"], timeout=1)
        except CheckFailure as exc:
            assert "exceeded 1s" in str(exc)
        else:
            raise AssertionError("Docker command timeout must fail closed")

    container_id, calls, fake = _runtime_docker_fixture()
    good_probe = subprocess.CompletedProcess([], 1, stdout=b"", stderr=b"touch: Read-only file system")
    with (
        mock.patch(__name__ + ".shutil.which", return_value="/usr/bin/docker"),
        mock.patch(__name__ + ".inspect_local_image", return_value=("sha256:" + "a" * 64, {})),
        mock.patch(__name__ + ".docker", side_effect=fake),
        mock.patch(__name__ + ".wait_ready"),
        mock.patch(__name__ + ".subprocess.run", return_value=good_probe) as run,
    ):
        check_runtime("local-tag")
        assert run.call_args.kwargs["timeout"] == 5
    args_only = [args for args, _ in calls]
    for operation in ("start", "restart", "stop", "inspect", "exec", "rm"):
        for args in (call for call in args_only if call[0] == operation):
            assert container_id in args, f"{operation} did not use immutable container ID"
    assert any(args[:3] == ["stop", "--time", str(DEFAULT_STOP_TIMEOUT)] for args in args_only)
    assert any(args == ["rm", "--force", container_id] for args in args_only)
    assert any(args[:2] == ["volume", "rm"] for args in args_only)

    container_id, calls, fake = _runtime_docker_fixture(relabel_before_cleanup=True)
    arbitrary_probe_error = subprocess.CompletedProcess([], 1, stdout=b"", stderr=b"Operation not permitted")
    with (
        mock.patch(__name__ + ".shutil.which", return_value="/usr/bin/docker"),
        mock.patch(__name__ + ".inspect_local_image", return_value=("sha256:" + "a" * 64, {})),
        mock.patch(__name__ + ".docker", side_effect=fake),
        mock.patch(__name__ + ".wait_ready"),
        mock.patch(__name__ + ".subprocess.run", return_value=arbitrary_probe_error),
        mock.patch("sys.stderr"),
    ):
        try:
            check_runtime("local-tag")
        except CheckFailure as exc:
            assert "unexpected reason" in str(exc)
        else:
            raise AssertionError("arbitrary rootfs probe failures must not pass")
    args_only = [args for args, _ in calls]
    assert ["rm", "--force", container_id] in args_only
    assert not any(args[:2] == ["volume", "rm"] for args in args_only)

    for readonly, network, expected in (
        (False, "none", "does not report a read-only"),
        (True, "bridge", "does not report network mode none"),
    ):
        container_id, calls, fake = _runtime_docker_fixture(
            readonly_rootfs=readonly, network_mode=network,
        )
        with (
            mock.patch(__name__ + ".shutil.which", return_value="/usr/bin/docker"),
            mock.patch(__name__ + ".inspect_local_image", return_value=("sha256:" + "a" * 64, {})),
            mock.patch(__name__ + ".docker", side_effect=fake),
            mock.patch(__name__ + ".wait_ready"),
            mock.patch("sys.stderr"),
        ):
            try:
                check_runtime("local-tag")
            except CheckFailure as exc:
                assert expected in str(exc)
            else:
                raise AssertionError(f"runtime config {expected!r} must fail closed")
        assert ["rm", "--force", container_id] in [args for args, _ in calls]
    print("PASS: offline full-sequence, timeout, rootfs, ID, and cleanup checks")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", nargs="?", help="tag or ID of a locally built image")
    parser.add_argument("--startup-timeout", type=float, default=20)
    parser.add_argument("--stop-timeout", type=int, default=DEFAULT_STOP_TIMEOUT)
    parser.add_argument("--self-test", action="store_true", help="run offline failure-path checks")
    args = parser.parse_args()
    if args.self_test:
        self_test()
        return 0
    if not args.image:
        parser.error("image is required unless --self-test is used")
    if args.startup_timeout <= 0 or args.stop_timeout <= 0:
        parser.error("timeouts must be positive")
    try:
        check_runtime(args.image, args.startup_timeout, args.stop_timeout)
    except (CheckFailure, OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"service image check failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
