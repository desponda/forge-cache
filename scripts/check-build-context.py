#!/usr/bin/env python3
"""Reconstruct Docker COPY inputs and compile the Rust service offline."""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


CHECKER_PATH = Path(__file__).with_name("check-service-context.py")
CHECKER_SPEC = importlib.util.spec_from_file_location("service_context_checker", CHECKER_PATH)
if CHECKER_SPEC is None or CHECKER_SPEC.loader is None:
    raise RuntimeError(f"cannot load {CHECKER_PATH}")
CHECKER = importlib.util.module_from_spec(CHECKER_SPEC)
CHECKER_SPEC.loader.exec_module(CHECKER)

CONTEXT_COPIES = [("native/", "native/"), ("proto/", "proto/")]
STAGE_COPIES = [("build", "/forge-service", "/usr/local/bin/forge-service")]
SERVICE_MANIFEST = "native/service/Cargo.toml"
BUILD_TIMEOUT_SECONDS = 1800


class BuildContextError(RuntimeError):
    pass


def dockerfile_copy_layout(text: str) -> list[tuple[str, str]]:
    """Accept the repository's explicit context and build-stage COPY forms."""
    context_copies: list[tuple[str, str]] = []
    stage_copies: list[tuple[str, str, str]] = []
    logical_lines: list[str] = []
    pending = ""
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.endswith("\\"):
            pending += line[:-1] + " "
        else:
            logical_lines.append(pending + line)
            pending = ""
    if pending:
        raise BuildContextError("Dockerfile ends with an incomplete continuation")

    for line in logical_lines:
        try:
            words = shlex.split(line, comments=True)
        except ValueError as exc:
            raise BuildContextError(f"invalid Dockerfile instruction: {line}") from exc
        if not words:
            continue
        instruction = words[0].upper()
        if instruction == "ADD":
            raise BuildContextError("ADD is unsupported; build inputs must use the reviewed COPY layout")
        if instruction != "COPY":
            continue
        if len(words) == 4 and words[1].startswith("--from="):
            source_stage = words[1][7:]
            stage_copies.append((source_stage, words[2], words[3]))
        elif len(words) == 3:
            context_copies.append((words[1], words[2]))
        else:
            raise BuildContextError(f"unsupported COPY syntax: {line}")

    if context_copies != CONTEXT_COPIES:
        raise BuildContextError(
            f"context COPY layout changed: expected {CONTEXT_COPIES!r}, got {context_copies!r}"
        )
    if stage_copies != STAGE_COPIES:
        raise BuildContextError(
            f"stage COPY layout changed: expected {STAGE_COPIES!r}, got {stage_copies!r}"
        )
    return context_copies


def reconstruct_context(
    repository: Path, destination: Path, tracked: list[str],
    ignore_text: str, dockerfile_text: str,
) -> list[str]:
    absent, excluded = CHECKER.validate_context(ignore_text, tracked)
    if absent or excluded:
        details = []
        if absent:
            details.append("missing tracked inputs: " + ", ".join(absent))
        if excluded:
            details.append("excluded inputs: " + ", ".join(excluded))
        raise BuildContextError("; ".join(details))

    copies = dockerfile_copy_layout(dockerfile_text)
    rules = CHECKER.parse_rules(ignore_text)
    included_paths = [path for path in tracked if CHECKER.included(path, rules)]
    copied: list[str] = []
    for source, target in copies:
        source_prefix = source.rstrip("/") + "/"
        target_prefix = target.rstrip("/") + "/"
        paths = [path for path in included_paths if path.startswith(source_prefix)]
        if not paths:
            raise BuildContextError(f"COPY source has no tracked allowlisted files: {source}")
        for relative in paths:
            parts = Path(relative).parts
            if Path(relative).is_absolute() or ".." in parts:
                raise BuildContextError(f"unsafe tracked path in build context: {relative}")
            source_path = repository / relative
            cursor = repository
            for part in parts:
                cursor = cursor / part
                if cursor.is_symlink():
                    raise BuildContextError(f"symlink in build input is unsupported: {relative}")
            if not source_path.is_file():
                raise BuildContextError(f"tracked build input is not a regular file: {relative}")
            target_path = destination / target_prefix / Path(*parts[1:])
            target_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source_path, target_path)
            copied.append(relative)
    return sorted(copied)


def run(command: list[str], *, cwd: Path, env: dict[str, str], timeout: int) -> str:
    try:
        result = subprocess.run(
            command, cwd=cwd, env=env, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, timeout=timeout, check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise BuildContextError(f"command exceeded {timeout}s: {' '.join(command)}") from exc
    if result.returncode:
        output = "\n".join((result.stdout + "\n" + result.stderr).splitlines()[-60:])
        raise BuildContextError(
            f"command failed ({result.returncode}): {' '.join(command)}\n{output}"
        )
    return result.stdout


def select_target(target: str | None, *, cwd: Path, env: dict[str, str], timeout: int) -> tuple[str, list[str]]:
    if target is not None:
        installed = run(["rustup", "target", "list", "--installed"], cwd=cwd, env=env, timeout=timeout)
        available = set(installed.splitlines())
        if target not in available:
            raise BuildContextError(f"Rust target {target!r} is not installed locally; no target will be downloaded")
        return target, ["--target", target]

    version = run(["rustc", "-vV"], cwd=cwd, env=env, timeout=timeout)
    host = next((line[6:] for line in version.splitlines() if line.startswith("host: ")), None)
    if not host:
        raise BuildContextError("rustc -vV did not report the host target")
    if "-linux-" in host:
        return host, []

    installed = run(["rustup", "target", "list", "--installed"], cwd=cwd, env=env, timeout=timeout)
    available = set(installed.splitlines())
    architecture = host.split("-", 1)[0]
    linux_target = f"{architecture}-unknown-linux-gnu"
    if linux_target not in available:
        raise BuildContextError(
            f"host target {host!r} is not Linux and {linux_target!r} is not installed locally; "
            "no target will be downloaded"
        )
    return linux_target, ["--target", linux_target]


def compile_isolated(
    repository: Path, *, cargo: str = "cargo", target: str | None = None,
    timeout: int = BUILD_TIMEOUT_SECONDS,
) -> tuple[int, str | None]:
    tracked = CHECKER.tracked_paths(repository)
    ignore_text = (repository / "deploy/Dockerfile.dockerignore").read_text()
    dockerfile_text = (repository / "deploy/Dockerfile").read_text()
    environment = os.environ.copy()
    environment["CARGO_NET_OFFLINE"] = "true"

    with tempfile.TemporaryDirectory(prefix="forge-build-context-") as temporary:
        isolated = Path(temporary)
        copied = reconstruct_context(repository, isolated, tracked, ignore_text, dockerfile_text)
        selected, target_flags = select_target(target, cwd=isolated, env=environment, timeout=10)
        environment["CARGO_TARGET_DIR"] = str(isolated / "target")
        manifest = isolated / SERVICE_MANIFEST

        metadata_command = [
            cargo, "metadata", "--offline", "--locked", "--format-version", "1",
            "--filter-platform", selected,
            "--manifest-path", str(manifest),
        ]
        metadata = json.loads(run(metadata_command, cwd=isolated, env=environment, timeout=timeout))
        if not any(package.get("name") == "forge-service" for package in metadata.get("packages", [])):
            raise BuildContextError("Cargo metadata did not resolve the forge-service package")

        check_command = [
            cargo, "check", "--offline", "--locked", "--manifest-path", str(manifest),
            "--bin", "forge-service", *target_flags,
        ]
        run(check_command, cwd=isolated, env=environment, timeout=timeout)
        return len(copied), target or selected


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent)
    parser.add_argument("--cargo", default="cargo", help="locally installed Cargo executable")
    parser.add_argument("--target", help="optional Rust target; it must already be installed")
    parser.add_argument("--timeout", type=int, default=BUILD_TIMEOUT_SECONDS)
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    repository = args.root.resolve()
    try:
        copied, target = compile_isolated(repository, cargo=args.cargo, target=args.target, timeout=args.timeout)
    except (BuildContextError, OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"offline build-context check failed: {exc}", file=sys.stderr)
        return 1
    print(f"offline build-context check passed: {copied} tracked COPY inputs; Rust target={target or 'host'}")
    print("Cargo metadata and cargo check --offline --locked passed in an isolated temporary tree")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
