"""Offline build adapter for the three std-only Forge utilities."""

def _run(ctx, mnemonic, inputs, output, body, paths = [], args = []):
    ctx.actions.run_shell(
        inputs = [ctx.file._run_id, ctx.file._toolchain] + inputs,
        outputs = [output],
        arguments = [ctx.file._run_id.path, ctx.file._toolchain.path, output.path] + paths + args,
        command = 'set -eu; test -s "$1"; test -s "$2"; shift 2; ' + body,
        use_default_shell_env = True,
        mnemonic = mnemonic,
    )

def _utility(ctx):
    name = ctx.label.name
    src = ctx.file.src
    sources = [src] + ctx.files.modules
    binary = ctx.actions.declare_file(name + ".bin")
    tests = ctx.actions.declare_file(name + ".tests.bin")
    passed = ctx.actions.declare_file(name + ".tests.ok")
    report = ctx.actions.declare_file(name + ".report")
    compile = 'exec "$RUSTC" --edition=2024 --crate-name "$3" --remap-path-prefix "$PWD=." -Cstrip=symbols -Copt-level=1 "$2" -o "$1"'
    crate_name = "onboard_" + name
    _run(ctx, "OnboardCompile", sources, binary, compile, [src.path, crate_name])
    _run(ctx, "OnboardCompileTests", sources, tests, compile + " --test", [src.path, crate_name])
    _run(ctx, "OnboardTest", [tests], passed, '"$2" --test-threads=1 >&2; printf "pass\n" >"$1"', [tests.path])

    if ctx.files.snapshots:
        # disk-deltas deliberately refuses symlink inputs. Copy the sandbox
        # inputs to regular temporary files before invoking the real tool.
        body = """
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
cp -- "$3" "$tmp/before"
cp -- "$4" "$tmp/after"
"$2" "$tmp/before" "$tmp/after" 2048 >"$1"
"""
        _run(ctx, "OnboardReport", [binary] + ctx.files.snapshots, report, body, [binary.path] + [f.path for f in ctx.files.snapshots])
    else:
        _run(ctx, "OnboardReport", [binary], report, 'out=$1; shift; "$@" >"$out"', [binary.path], ctx.attr.arguments)
    return [
        DefaultInfo(files = depset([binary, tests, passed, report])),
        OutputGroupInfo(reports = depset([report])),
    ]

def _release(ctx):
    reports = [dep[OutputGroupInfo].reports.to_list()[0] for dep in ctx.attr.deps]
    rollup = ctx.actions.declare_file("release.report")
    _run(ctx, "OnboardRollup", reports, rollup, 'out=$1; shift; cat -- "$@" >"$out"', [f.path for f in reports])
    return [DefaultInfo(files = depset([rollup], transitive = [dep[DefaultInfo].files for dep in ctx.attr.deps]))]

def _common():
    return {
        "_run_id": attr.label(default = Label("//:run-id"), allow_single_file = True),
        "_toolchain": attr.label(default = Label("//:toolchain.receipt"), allow_single_file = True),
    }

utility = rule(
    implementation = _utility,
    attrs = dict(
        _common(),
        src = attr.label(mandatory = True, allow_single_file = [".rs"]),
        modules = attr.label_list(allow_files = [".rs"]),
        snapshots = attr.label_list(allow_files = [".stat"]),
        arguments = attr.string_list(),
    ),
)

release = rule(
    implementation = _release,
    attrs = dict(_common(), deps = attr.label_list(mandatory = True)),
)
