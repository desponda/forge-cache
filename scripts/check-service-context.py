#!/usr/bin/env python3
"""Check that the Docker build context contains tracked Rust service inputs."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path


REQUIRED_PREFIXES = (
    "native/src/segment/",
    "native/service/src/",
    "native/service/protocol/",
    "proto/",
)
REQUIRED_FILES = (
    "native/Cargo.toml",
    "native/src/lib.rs",
    "native/src/segment.rs",
    "native/src/segment/stream.rs",
    "native/service/Cargo.toml",
    "native/service/Cargo.lock",
    "native/service/build.rs",
    "native/service/src/lib.rs",
    "native/service/src/main.rs",
    "native/service/protocol/migration.proto",
    "native/service/ui/index.html",
    "native/service/ui/app.js",
    "native/service/ui/app.css",
    "proto/build/bazel/remote/execution/v2/remote_execution.proto",
    "proto/google/bytestream/bytestream.proto",
)


def _pattern_regex(pattern: str) -> re.Pattern[str]:
    """Translate the small Docker ignore glob subset used by this repository."""
    out = "^"
    i = 0
    while i < len(pattern):
        if pattern[i : i + 2] == "**":
            out += ".*"
            i += 2
        elif pattern[i] == "*":
            out += "[^/]*"
            i += 1
        elif pattern[i] == "?":
            out += "[^/]"
            i += 1
        elif pattern[i] in "[]{}\\":
            raise ValueError(f"unsupported Docker ignore syntax in {pattern!r}")
        else:
            out += re.escape(pattern[i])
            i += 1
    return re.compile(out + "$")


def parse_rules(text: str) -> list[tuple[bool, re.Pattern[str]]]:
    rules = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        include = line.startswith("!")
        if include:
            line = line[1:]
        line = line.strip("/")
        if not line:
            raise ValueError("empty Docker ignore pattern")
        rules.append((include, _pattern_regex(line)))
    return rules


def included(path: str, rules: list[tuple[bool, re.Pattern[str]]]) -> bool:
    # Docker patterns apply to a directory and everything beneath it.
    parts = path.split("/")
    candidates = ["/".join(parts[:i]) for i in range(1, len(parts) + 1)]
    keep = True
    for include, regex in rules:
        if any(regex.fullmatch(candidate) for candidate in candidates):
            keep = include
    return keep


def required_paths(tracked: list[str]) -> list[str]:
    required = set(REQUIRED_FILES)
    required.update(path for path in tracked if path.startswith(REQUIRED_PREFIXES))
    return sorted(required)


def check(ignore_text: str, tracked: list[str]) -> list[str]:
    absent, excluded = validate_context(ignore_text, tracked)
    return sorted(absent + excluded)


def validate_context(ignore_text: str, tracked: list[str]) -> tuple[list[str], list[str]]:
    rules = parse_rules(ignore_text)
    tracked_set = set(tracked)
    absent = sorted(path for path in REQUIRED_FILES if path not in tracked_set)
    excluded = sorted(
        path for path in required_paths(tracked)
        if path in tracked_set and not included(path, rules)
    )
    return absent, excluded


def tracked_paths(root: Path) -> list[str]:
    result = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, check=True, capture_output=True
    )
    return [item.decode() for item in result.stdout.split(b"\0") if item]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Git checkout")
    parser.add_argument(
        "--ignore", type=Path, default=Path("deploy/Dockerfile.dockerignore"),
        help="ignore file, relative to --root unless absolute",
    )
    args = parser.parse_args()
    root = args.root.resolve()
    ignore = args.ignore if args.ignore.is_absolute() else root / args.ignore
    try:
        absent, excluded = validate_context(ignore.read_text(), tracked_paths(root))
    except (OSError, subprocess.CalledProcessError, ValueError) as exc:
        print(f"service context check: {exc}", file=sys.stderr)
        return 2
    if absent or excluded:
        if absent:
            print("missing required tracked build inputs:")
        for path in absent:
            print(f"  {path}")
        if excluded:
            print("excluded required Docker build inputs:")
        for path in excluded:
            print(f"  {path}")
        return 1
    print("service Docker build context includes all tracked production inputs")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
