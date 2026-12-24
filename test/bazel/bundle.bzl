"""Small deterministic file actions with separately requested metadata."""

def _bundle(ctx):
    output = ctx.actions.declare_file(ctx.label.name + ".bundle")
    sources = ctx.actions.declare_file(ctx.label.name + ".sources")
    ctx.actions.run_shell(
        mnemonic = "BundleJS",
        inputs = ctx.files.srcs,
        outputs = [output],
        arguments = [output.path] + [f.path for f in ctx.files.srcs],
        command = """out="$1"; shift; /bin/cat "$@" > "$out" """,
    )
    ctx.actions.run_shell(
        mnemonic = "SourceIndex",
        inputs = [output],
        outputs = [sources],
        arguments = [output.path, sources.path],
        command = """LC_ALL=C /usr/bin/wc -c < "$1" > "$2" """,
    )
    return [
        DefaultInfo(files = depset([output])),
        OutputGroupInfo(source_index = depset([sources])),
    ]

bundle = rule(
    implementation = _bundle,
    attrs = {"srcs": attr.label_list(allow_files = [".js"])},
)
