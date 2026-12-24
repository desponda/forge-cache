"""Offline fixtures for scripts/check-build-context.py."""

from __future__ import annotations

import importlib.util
import tempfile
import unittest
from pathlib import Path
from unittest import mock


SCRIPT = Path(__file__).with_name("check-build-context.py")
SPEC = importlib.util.spec_from_file_location("build_context_checker", SCRIPT)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError(f"cannot load {SCRIPT}")
BUILD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BUILD)


DOCKERFILE = """FROM rust:local AS build
WORKDIR /build
COPY native/ native/
COPY proto/ proto/
RUN cargo build
FROM debian:local
COPY --from=build /forge-service /usr/local/bin/forge-service
"""
IGNORE = """**
!native/Cargo.toml
!native/src/lib.rs
!native/src/segment.rs
!native/src/segment/*.rs
!native/service/Cargo.toml
!native/service/Cargo.lock
!native/service/build.rs
!native/service/src/*.rs
!native/service/src/**/*.rs
!native/service/protocol/*.proto
!native/service/ui/index.html
!native/service/ui/app.js
!native/service/ui/app.css
!proto/**
"""


class BuildContextFixtureTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="forge-build-context-fixture-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "checkout"
        self.root.mkdir()
        self.files = {
            "native/Cargo.toml": "[package]\nname='fixture'\n",
            "native/src/lib.rs": "pub fn fixture() {}\n",
            "native/src/segment/stream.rs": "// stream\n",
            "native/src/segment.rs": "pub struct Segment;\n",
            "native/service/Cargo.toml": "[package]\nname='forge-service'\n",
            "native/service/Cargo.lock": "version = 4\n",
            "native/service/build.rs": "fn main() {}\n",
            "native/service/src/lib.rs": "pub mod fixture;\n",
            "native/service/src/main.rs": "mod fixture;\n",
            "native/service/src/nested/fixture.rs": "pub fn loaded() {}\n",
            "native/service/protocol/migration.proto": "syntax = 'proto3';\n",
            "native/service/ui/index.html": "<html></html>\n",
            "native/service/ui/app.js": "void 0;\n",
            "native/service/ui/app.css": "body {}\n",
            "proto/build/bazel/remote/execution/v2/remote_execution.proto": "syntax = 'proto3';\n",
            "proto/google/bytestream/bytestream.proto": "syntax = 'proto3';\n",
            "proto/google/rpc/status.proto": "syntax = 'proto3';\n",
            "native/service/ignored.tmp": "must not be copied\n",
            "native/untracked.tmp": "not in git ls-files fixture\n",
        }
        for relative, content in self.files.items():
            path = self.root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
        self.tracked = sorted(path for path in self.files if path != "native/untracked.tmp")

    def test_reconstructs_only_tracked_allowlisted_copy_inputs(self):
        target = Path(self.temporary.name) / "context"
        target.mkdir()
        copied = BUILD.reconstruct_context(self.root, target, self.tracked, IGNORE, DOCKERFILE)
        expected = sorted(path for path in self.tracked if not path.endswith("ignored.tmp"))
        self.assertEqual(copied, expected)
        for relative in expected:
            self.assertEqual((target / relative).read_text(), self.files[relative])
        self.assertFalse((target / "native/untracked.tmp").exists())
        self.assertFalse((target / "native/service/ignored.tmp").exists())

    def test_missing_required_inputs_fail(self):
        for missing in (
            "native/src/segment/stream.rs",
            "native/service/Cargo.toml",
            "native/service/src/main.rs",
            "native/service/ui/app.js",
            "native/service/protocol/migration.proto",
            "proto/google/bytestream/bytestream.proto",
        ):
            with self.subTest(missing=missing):
                tracked = [path for path in self.tracked if path != missing]
                with self.assertRaisesRegex(BUILD.BuildContextError, "missing tracked inputs"):
                    BUILD.reconstruct_context(
                        self.root, Path(self.temporary.name) / "absent", tracked, IGNORE, DOCKERFILE
                    )

    def test_excluded_active_rust_and_proto_inputs_fail(self):
        ignore = IGNORE.replace("!native/service/src/*.rs\n", "").replace(
            "!native/service/src/**/*.rs\n", ""
        )
        with self.assertRaisesRegex(BUILD.BuildContextError, "excluded inputs"):
            BUILD.reconstruct_context(
                self.root, Path(self.temporary.name) / "excluded", self.tracked, ignore, DOCKERFILE
            )
        with self.assertRaisesRegex(BUILD.BuildContextError, "excluded inputs"):
            BUILD.reconstruct_context(
                self.root, Path(self.temporary.name) / "excluded-proto", self.tracked,
                IGNORE.replace("!proto/**\n", ""), DOCKERFILE,
            )

    def test_unsupported_context_copy_layout_fails_closed(self):
        for dockerfile in (
            DOCKERFILE.replace("COPY proto/ proto/", "COPY proto/*.proto proto/"),
            DOCKERFILE.replace("COPY proto/ proto/", "ADD proto/ proto/"),
            DOCKERFILE.replace("COPY --from=build /forge-service /usr/local/bin/forge-service", ""),
        ):
            with self.subTest(dockerfile=dockerfile):
                with self.assertRaises(BUILD.BuildContextError):
                    BUILD.dockerfile_copy_layout(dockerfile)

    def test_selects_only_an_installed_linux_target_off_linux_host(self):
        with mock.patch.object(BUILD, "run", side_effect=[
            "rustc 1.99.0\nhost: aarch64-apple-darwin\n",
            "aarch64-apple-darwin\naarch64-unknown-linux-gnu\n",
        ]):
            self.assertEqual(
                BUILD.select_target(None, cwd=self.root, env={}, timeout=1),
                ("aarch64-unknown-linux-gnu", ["--target", "aarch64-unknown-linux-gnu"]),
            )
        with mock.patch.object(BUILD, "run", side_effect=["aarch64-apple-darwin\n"]):
            with self.assertRaisesRegex(BUILD.BuildContextError, "not installed locally"):
                BUILD.select_target("aarch64-unknown-linux-gnu", cwd=self.root, env={}, timeout=1)


if __name__ == "__main__":
    unittest.main()
