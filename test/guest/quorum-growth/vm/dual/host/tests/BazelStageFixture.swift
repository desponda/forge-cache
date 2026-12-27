import Foundation

private func refuses(_ label: String, _ diagnostic: String, _ root: URL) throws {
    do {
        _ = try verifiedBazelRepairRuntime(root)
    } catch {
        try require(String(describing: error).contains(diagnostic),
                    "\(label) produced a different failure: \(error)")
        return
    }
    throw Failure("accepted invalid Bazel stage: \(label)")
}

@main
enum BazelStageFixture {
    static func main() throws {
        let args = CommandLine.arguments
        try require(args.count == 3, "expected disposable pilot and stock stage paths")
        let root = URL(fileURLWithPath: args[1], isDirectory: true)
        let stock = URL(fileURLWithPath: args[2], isDirectory: true)
        try require(try verifiedBazelRepairRuntime(stock) == nil, "stock stage enabled the Bazel pilot")
        let unexpected = stock.appendingPathComponent("inputs/bazel-pins")
        try Data("stray input\n".utf8).write(to: unexpected)
        try refuses("unselected input", "unselected Bazel", stock)
        let kitPins = try String(contentsOf: root.appendingPathComponent("inputs/bazel-pins"), encoding: .utf8)
        let hashes = kitPins.split(whereSeparator: \.isWhitespace)
        try require(hashes.count == 2, "staged kit did not supply two runtime pins")
        let runtime = "bazel_sha=\(hashes[0]) rootfs_sha=\(hashes[1])"
        try require(try verifiedBazelRepairRuntime(root) == runtime, "canonical manifests did not verify the staged kit")
        for phase in ["fresh", "reopen", "disk-loss", "live-loss"] {
            let alias = root.appendingPathComponent("\(phase)/bin/bazel-pins")
            try FileManager.default.createSymbolicLink(atPath: alias.path, withDestinationPath: "missing-kit-pins")
            try refuses("Bazel stage asset in \(phase)", "unexpected Bazel input in \(phase)", root)
            try FileManager.default.removeItem(at: alias)
        }

        let manifest = root.appendingPathComponent("live-repair-inputs.sha256")
        let original = try String(contentsOf: manifest, encoding: .utf8)
        let name = "live-repair/bin/bazel-hit.sh"
        let lines = original.split(separator: "\n").map(String.init)
        guard let row = lines.first(where: { $0.hasSuffix("  \(name)") }) else {
            throw Failure("fixture requires the real two-space shasum output")
        }
        let digest = String(row.prefix(64))
        let wrongDigest = String(repeating: "0", count: 64)
        let cases = [
            ("single separator", "\(digest) \(name)", "incomplete pinned Bazel input set"),
            ("triple separator", "\(digest)   \(name)", "incomplete pinned Bazel input set"),
            ("path alias", "\(digest)  live-repair/bin/./bazel-hit.sh", "incomplete pinned Bazel input set"),
            ("malformed digest", "\(String(repeating: "g", count: 64))  \(name)", "invalid or duplicate"),
            ("duplicate row", "\(row)\n\(row)", "invalid or duplicate"),
            ("rewritten digest", "\(wrongDigest)  \(name)", "pins differ across stage manifests")
        ]
        for (label, replacement, diagnostic) in cases {
            let altered = original.replacingOccurrences(of: row, with: replacement)
            try Data(altered.utf8).write(to: manifest)
            try refuses(label, diagnostic, root)
        }
        try Data(original.dropLast().utf8).write(to: manifest)
        try refuses("unterminated manifest", "invalid Bazel input manifest", root)
        try Data(original.utf8).write(to: manifest)

        // Agreeing manifests are insufficient if they pin an alternate kit.
        let inputsManifest = root.appendingPathComponent("inputs.sha256")
        let inputRows = try String(contentsOf: inputsManifest, encoding: .utf8)
        try require(inputRows.contains("\(hashes[0])  inputs/bazel-linux-arm64\n") &&
                    original.contains("\(hashes[0])  live-repair/bin/bazel-linux-arm64\n"),
                    "missing original launcher pins")
        for (path, rows, prefix) in [(inputsManifest, inputRows, "inputs"), (manifest, original, "live-repair/bin")] {
            let expected = "\(hashes[0])  \(prefix)/bazel-linux-arm64\n"
            let alternate = "\(wrongDigest)  \(prefix)/bazel-linux-arm64\n"
            try Data(rows.replacingOccurrences(of: expected, with: alternate).utf8).write(to: path)
        }
        try refuses("alternate kit pin agreed by both manifests", "wrong installed-kit Bazel input: bazel-linux-arm64", root)
        try Data(inputRows.utf8).write(to: inputsManifest)
        try Data(original.utf8).write(to: manifest)

        let file = root.appendingPathComponent(name)
        let bytes = try bounded(file, 32 << 10)
        try Data("rewritten bytes\n".utf8).write(to: file, options: .atomic)
        try refuses("rewritten share asset", "Bazel input differs from its pin: bazel-hit.sh", root)
        try FileManager.default.removeItem(at: file)
        try FileManager.default.createSymbolicLink(at: file,
            withDestinationURL: root.appendingPathComponent("inputs/bazel-hit.sh"))
        try refuses("same-content symlink", name, root)
        try FileManager.default.removeItem(at: file)
        try bytes.write(to: file)

        let selector = root.appendingPathComponent("live-repair/bin/bazel-live-repair-plan")
        let selectorBytes = try bounded(selector, 128)
        try FileManager.default.removeItem(at: selector)
        try refuses("one-sided selector", "partial Bazel live-repair selector", root)
        try selectorBytes.write(to: selector)
        try require(try verifiedBazelRepairRuntime(root) == runtime, "restored pilot stage did not pass")
        print("Bazel Swift stage fixture passed")
    }
}
