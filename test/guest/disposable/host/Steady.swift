import Darwin
import Foundation

// The old pin is layout evidence only. The steady slot list is the sole
// source for disk attachments, NICs and serial logs.
struct SteadyEvidence {
    static let slots = [1, 2, 4, 5, 6, 7]

    let retiredPin: String
    private let archived: [String: Data]
    private let disks: [Int: String]

    init(root: URL, bin: URL) throws {
        let reopen = root.appendingPathComponent("reopen")
        let prior = reopen.appendingPathComponent("bin")
        try directory(reopen)
        try directory(prior)
        let retired = try readEvidence(bin.appendingPathComponent("retired-map"), limit: 284)
        let members = try readEvidence(prior.appendingPathComponent("members"), limit: 284)
        try require(retired.count == 284 && retired == members && retired.starts(with: "19101=".utf8),
                    "retired-map differs from the original reopen layout")
        let pin = retired.dropFirst(6).prefix(64)
        try require(pin.allSatisfy { (48...57).contains($0) || (97...102).contains($0) }
                    && pin.contains { $0 != 48 }, "invalid retired CAS pin")
        retiredPin = String(decoding: pin, as: UTF8.self)

        var archived = ["members": members]
        for name in ["candidate", "roots", "active-1", "active-2"] {
            archived[name] = try readEvidence(prior.appendingPathComponent(name), limit: 1025)
        }
        self.archived = archived

        let log = try readEvidence(reopen.appendingPathComponent("host.log"), limit: 1 << 20)
        let lines = String(decoding: log, as: UTF8.self).split(separator: "\n")
        try require(lines.last?.hasPrefix("HOST_COMPLETE phase=reopen ms=") == true,
                    "steady boot requires the completed reopen phase")
        var disks: [Int: String] = [:]
        for line in lines where line.hasPrefix("HOST_DISK ") {
            let fields = line.split(separator: " ", omittingEmptySubsequences: false)
            guard fields.count == 4, fields[1].hasPrefix("slot="), fields[2].hasPrefix("id="),
                  let slot = Int(fields[1].dropFirst(5)), (1...7).contains(slot), fields[1] == "slot=\(slot)",
                  fields[3].hasPrefix("ms="),
                  disks.updateValue(String(fields[2].dropFirst(3)), forKey: slot) == nil else {
                throw Failure("invalid or repeated reopen disk identity")
            }
        }
        try require(disks.count == 7 && Set(disks.values).count == 7, "incomplete reopen disk evidence")
        self.disks = disks
    }

    func checkDisk(_ id: String, slot: Int) throws {
        try require(Self.slots.contains(slot) && disks[slot] == id,
                    "steady disk differs from reopen at slot \(slot)")
    }

    func checkMarker(_ name: String, _ bytes: Data) throws {
        switch name {
        case "go", "all-active", "finish":
            try require(bytes.isEmpty, "nonempty steady gate \(name)")
        default:
            try require(archived[name] == bytes, "steady \(name) differs from the reopen evidence")
        }
    }
}

private func readEvidence(_ path: URL, limit: Int) throws -> Data {
    let fd = open(path.path, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC)
    guard fd >= 0 else { throw systemFailure("open \(path.lastPathComponent)") }
    let file = FileHandle(fileDescriptor: fd, closeOnDealloc: true)
    var info = stat()
    try require(fstat(fd, &info) == 0 && info.st_mode & S_IFMT == S_IFREG
                && info.st_size > 0 && info.st_size <= limit, "invalid evidence file \(path.lastPathComponent)")
    let bytes = try file.read(upToCount: limit + 1) ?? Data()
    try require(bytes.count == info.st_size && bytes.last == 10,
                "incomplete evidence file \(path.lastPathComponent)")
    return bytes
}
