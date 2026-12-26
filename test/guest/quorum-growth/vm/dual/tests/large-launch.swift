import CryptoKit
import Foundation

private func must(_ ok: Bool, _ detail: String) throws {
    if !ok { throw Failure(detail) }
}

private func refused(_ expected: String, _ test: () throws -> Void) throws {
    do { try test() }
    catch {
        try must(String(describing: error).contains(expected), "wanted \(expected), got \(error)")
        return
    }
    throw Failure("accepted invalid preparation: \(expected)")
}

private struct Trial {
    let root: URL
    let profile = "shared-large-append-v1\n"
    let boots = (1...12).map { String(format: "12345678-1234-1234-1234-%012d", $0) }
    let disks: [URL]
    let bootstrap: Data

    init(_ root: URL) throws {
        self.root = root
        disks = (1...12).map { root.appendingPathComponent("fresh/images/node\($0)/disk.img") }
        let cluster: [UInt8] = [91, 0, 0, 0, 0, 0, 0, 0]
        var body = Array("forge-catalog-config-2L\0".utf8) + cluster + [1, 0, 0, 0, 0, 0, 0, 0]
        for (i, member) in [UInt8(9), 7, 8].enumerated() {
            body += [member, 0, 0, 0, 0, 0, 0, 0, UInt8(1 + i), 75]
        }
        body.append(1)
        for i in 0..<3 {
            body += [UInt8(157 + i), 74] + Array(repeating: UInt8(101 + i), count: 32)
        }
        bootstrap = Data(body + SHA256.hash(data: body))

        let files = FileManager.default
        for path in ["inputs", "fresh/bin", "reopen/bin"] {
            try files.createDirectory(at: url(path), withIntermediateDirectories: true)
        }
        try put(profile, "inputs/profile")
        for phase in ["fresh", "reopen"] {
            try put(phase + "\n", "\(phase)/bin/settings")
            try put(profile, "\(phase)/bin/profile")
            for script in ["control-large.sh", "spool.sh"] {
                try put("# offline fixture\n", "\(phase)/bin/\(script)")
            }
        }
        for disk in disks {
            try files.createDirectory(at: disk.deletingLastPathComponent(), withIntermediateDirectories: true)
            try Data().write(to: disk)
            let file = try FileHandle(forWritingTo: disk)
            try file.truncate(atOffset: 805306368)
            try file.close()
        }
        try bootstrap.write(to: url("fresh/bin/catalog.conf"))
    }

    func url(_ path: String) -> URL { root.appendingPathComponent(path) }

    func put(_ text: String, _ path: String) throws { try Data(text.utf8).write(to: url(path)) }

    func logs() -> [[String]] {
        let pin = sha(bootstrap)
        return (1...12).map { slot in
            let boot = boots[slot - 1]
            var rows = ["DUAL_BOOT slot=\(slot) phase=fresh boot=\(boot)",
                        "DUAL_LARGE_PROFILE slot=\(slot) phase=fresh boot=\(boot) profile=shared-large-append-v1"]
            switch slot {
            case 1:
                rows += ["DUAL_BOOTSTRAP sha=\(pin) data=\(bootstrap.base64EncodedString())",
                         "DUAL_LARGE_SPOOL slot=1 boot=\(boot) path=/data/copy-spool empty=1",
                         "DUAL_CONTROL_COMPLETE boot=\(boot)"]
            case 2...7:
                let i = slot - 1
                rows += ["OWNER_READY slot=\(i) phase=fresh boot=\(boot) endpoint=192.0.2.\(4 * i - 2):\(19100 + i)",
                         "OWNER_COMPLETE slot=\(i) phase=fresh boot=\(boot) status=0"]
            case 8...10:
                let i = slot - 7
                let member = [9, 7, 8][i - 1]
                rows += ["VOTER_IDENTITY slot=\(i) phase=fresh cluster=91 member=\(member)",
                         "VOTER_READY slot=\(i) phase=fresh boot=\(boot) endpoint=http://198.51.100.\(i + 1):\(19200 + i)",
                         "VOTER_COMPLETE slot=\(i) phase=fresh boot=\(boot) status=143"]
            default:
                rows += ["DUAL_ROUTER slot=\(slot) boot=\(boot) sha=\(pin) parent=31:9 first=32:10 second=33:11 listener=socket:[77]",
                         "DUAL_LARGE_SPOOL slot=\(slot) boot=\(boot) path=/data/router-spool empty=1",
                         "DUAL_ROUTER_COMPLETE slot=\(slot) boot=\(boot)"]
            }
            return rows + ["FORGE_VM_EXIT=0"]
        }
    }

    func receipt(_ logs: [[String]]) throws {
        var host = ["HOST_PHASE phase=fresh"]
        for (index, disk) in disks.enumerated() {
            host.append("HOST_DISK slot=\(index + 1) id=\(try diskID(disk))")
        }
        host += ["peers-ready", "bootstrap-ready", "go", "stop"].map { "HOST_MARK name=\($0)" }
        for (index, rows) in logs.enumerated() {
            let slot = index + 1
            let text = rows.joined(separator: "\n") + "\n"
            try put(text, "fresh/node\(slot).log")
            host.append("HOST_CONSOLE slot=\(slot) boot=\(boots[index]) sha=\(sha(Data(text.utf8)))")
        }
        host += (1...4).map { "HOST_LAN slot=\($0) sent=23 drops=0 retries=0 isolated=0" }
        host.append("HOST_COMPLETE phase=fresh")
        try put(host.enumerated().map { "\($0.element) ms=\($0.offset)" }.joined(separator: "\n") + "\n", "fresh/host.log")
    }

    func reopen() throws { _ = try Launcher(root: root, phase: "reopen", large: true) }
}

private func run(_ root: URL) throws {
    let trial = try Trial(root)
    let valid = trial.logs()
    try trial.receipt(valid)
    try trial.reopen()

    try trial.put("shared-large-append-v2\n", "fresh/bin/profile")
    try refused("large selector differs across shares", trial.reopen)
    try trial.put(trial.profile, "fresh/bin/profile")

    try trial.put("", "reopen/bin/catalog.conf")
    try refused("bin/catalog.conf", trial.reopen)
    try FileManager.default.removeItem(at: trial.url("reopen/bin/catalog.conf"))

    try trial.put("DUAL_BOOT slot=11 phase=fresh boot=\(trial.boots[11])\n", "fresh/node12.log")
    try refused("invalid large boot at slot 12", trial.reopen)
    try trial.put("DUAL_BOOT slot=12", "fresh/node12.log")
    try refused("truncated large console at slot 12", trial.reopen)

    var changed = valid
    changed[1][2] = changed[1][2].replacingOccurrences(of: ":19101", with: ":19102")
    try trial.receipt(changed)
    try refused("role identity mismatch for slot 2", trial.reopen)

    changed = valid
    changed[11][2] = changed[11][2].replacingOccurrences(of: "second=33:11", with: "second=32:11")
    try trial.receipt(changed)
    try refused("large router reused a process ID", trial.reopen)

    changed = valid
    changed[0][2] = "DUAL_BOOTSTRAP sha=\(sha(trial.bootstrap)) data=malformed"
    try trial.receipt(changed)
    try refused("invalid bounded bootstrap encoding", trial.reopen)

    try trial.receipt(valid)
    let files = FileManager.default
    try files.moveItem(at: trial.disks[0], to: trial.url("saved-disk"))
    try files.moveItem(at: trial.disks[1], to: trial.disks[0])
    try files.moveItem(at: trial.url("saved-disk"), to: trial.disks[1])
    try refused("fresh large host receipt or disk identity differs", trial.reopen)
    try files.moveItem(at: trial.disks[1], to: trial.url("saved-disk"))
    try files.moveItem(at: trial.disks[0], to: trial.disks[1])
    try files.moveItem(at: trial.url("saved-disk"), to: trial.disks[0])
    try trial.reopen()
    try must(try files.contentsOfDirectory(atPath: trial.url("reopen").path) == ["bin"],
             "preparation unexpectedly created guest output")
    print("large launch preparation fixture passed")
}

try run(URL(fileURLWithPath: CommandLine.arguments[1], isDirectory: true))
