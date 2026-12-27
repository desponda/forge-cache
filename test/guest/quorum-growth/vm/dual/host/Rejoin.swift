import CryptoKit
import Darwin
import Foundation

let owner4GuestSlot = 5
let owner4Index = owner4GuestSlot - 1
let owner4RejoinLog = "node5-rejoin.log"
let owner4RejoinMarks = ["owner4-rejoined", "owner4-routes-ready", "owner4-repair-complete"]

func validateLiveRepairStage(_ root: URL) throws {
    let device = try directoryDevice(root)
    for path in ["inputs", "live-repair", "live-repair/bin"] {
        try require(try directoryDevice(root.appendingPathComponent(path)) == device,
                    "live-repair directory crosses a filesystem at \(path)")
    }
    let selector = Data("shared-large-live-repair-v1 owner=4\n".utf8)
    for path in ["inputs", "live-repair/bin"] {
        try require(try bounded(root.appendingPathComponent("\(path)/live-repair-plan"), selector.count) == selector,
                    "missing exact live-repair selector")
    }
    let profile = Data("\(sharedLargeProfile)\n".utf8)
    try require(try bounded(root.appendingPathComponent("live-repair/bin/profile"), profile.count) == profile,
                "wrong live-repair guest profile")
}

let bazelRepairPhaseSeconds = 980
let bazelRepairRecoverySeconds = 193
let bazelRepairControllerCPUs = 3
let bazelRepairControllerMemoryMiB = 2048

private let bazelRepairSelector = "bazel-live-repair-plan"
private let bazelRepairPins: [String: (size: Int, digest: String)] = [
    "bazel-input.bin": (16_777_253, "34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3"),
    "bazel-linux-arm64": (56_211_933, "2d86d36db0c9af15747ff02a80e6db11a45d68f868ea8f62f489505c474f0099"),
    "bazel-rootfs.tgz": (29_936_675, "a91d5a93010193712d346d761372b7c9db6dfcf093893161c64ca107f05914f2"),
]
private let bazelRepairAssets = [
    "bazel-live-repair-plan": 128,
    "bazel-live-repair.sh": 32 << 10,
    "bazel-hit.sh": 32 << 10,
    "bazel-pins": 130,
].merging(bazelRepairPins.mapValues { $0.size }) { _, size in size }

private func stageEntryExists(_ url: URL) throws -> Bool {
    var info = stat()
    if lstat(url.path, &info) == 0 { return true }
    if errno == ENOENT { return false }
    throw systemFailure(url.path)
}

func validateBazelRepairShares(_ root: URL) throws {
    for phase in ["fresh", "reopen", "disk-loss", "live-loss"] {
        let share = root.appendingPathComponent("\(phase)/bin", isDirectory: true)
        for name in bazelRepairAssets.keys.sorted() {
            try require(try !stageEntryExists(share.appendingPathComponent(name)),
                        "unexpected Bazel input in \(phase): \(name)")
        }
    }
}

private func stagedBazelHashes(_ manifest: URL, prefix: String) throws -> [String: String] {
    let data = try bounded(manifest, 16 << 10)
    guard let lines = String(data: data, encoding: .utf8), lines.last == "\n" else {
        throw Failure("invalid Bazel input manifest \(manifest.lastPathComponent)")
    }
    var hashes: [String: String] = [:]
    for line in lines.split(separator: "\n") {
        // Preserve shasum's two spaces. Splitting once leaves a space before the path.
        let fields = line.split(separator: " ", maxSplits: 2, omittingEmptySubsequences: false)
        guard fields.count == 3, fields[1].isEmpty, fields[2].hasPrefix(prefix) else { continue }
        let name = String(fields[2].dropFirst(prefix.count))
        guard bazelRepairAssets[name] != nil else { continue }
        let digest = String(fields[0])
        try require(hex(digest, count: 64) && line == "\(digest)  \(prefix)\(name)" &&
                    hashes.updateValue(digest, forKey: name) == nil,
                    "invalid or duplicate Bazel input hash for \(name)")
    }
    try require(hashes.count == bazelRepairAssets.count, "incomplete pinned Bazel input set")
    return hashes
}

private func bazelAssetHash(_ url: URL, limit: Int, device: UInt32) throws -> String {
    let fd = open(url.path, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC)
    guard fd >= 0 else { throw systemFailure(url.path) }
    let file = FileHandle(fileDescriptor: fd, closeOnDealloc: true)
    var info = stat()
    guard fstat(fd, &info) == 0, info.st_mode & S_IFMT == S_IFREG,
          info.st_size > 0, info.st_size <= limit, UInt32(bitPattern: info.st_dev) == device else {
        throw Failure("invalid or oversized Bazel input \(url.lastPathComponent)")
    }
    let size = Int(info.st_size)
    if let pin = bazelRepairPins[url.lastPathComponent] {
        try require(size == pin.size, "unexpected Bazel input size: \(url.lastPathComponent)")
    }
    var hasher = SHA256()
    var remaining = size
    while remaining > 0 {
        guard let block = try file.read(upToCount: min(remaining, 64 << 10)), !block.isEmpty else {
            throw Failure("truncated Bazel input \(url.lastPathComponent)")
        }
        hasher.update(data: block)
        remaining -= block.count
    }
    try require(try file.read(upToCount: 1)?.isEmpty != false,
                "Bazel input changed size \(url.lastPathComponent)")
    return hasher.finalize().map { String(format: "%02x", $0) }.joined()
}

/// Select the pilot only from the paired, sealed stage. Check both copies
/// before granting a longer deadline or allowing a live owner cut.
func verifiedBazelRepairRuntime(_ root: URL) throws -> String? {
    try validateBazelRepairShares(root)
    let inputs = root.appendingPathComponent("inputs", isDirectory: true)
    let share = root.appendingPathComponent("live-repair/bin", isDirectory: true)
    let selected = try stageEntryExists(inputs.appendingPathComponent(bazelRepairSelector))
    try require(try stageEntryExists(share.appendingPathComponent(bazelRepairSelector)) == selected,
                "partial Bazel live-repair selector")
    if !selected {
        for dir in [inputs, share] {
            for name in bazelRepairAssets.keys.sorted() {
                try require(try !stageEntryExists(dir.appendingPathComponent(name)),
                            "unselected Bazel live-repair input \(name)")
            }
        }
        return nil
    }
    let expected = Data("shared-large-bazel-live-repair-v1 owner=4\n".utf8)
    for dir in [inputs, share] {
        try require(try bounded(dir.appendingPathComponent(bazelRepairSelector), expected.count) == expected,
                    "invalid Bazel live-repair selector")
    }

    let expectedHashes = try stagedBazelHashes(root.appendingPathComponent("inputs.sha256"), prefix: "inputs/")
    try require(try stagedBazelHashes(root.appendingPathComponent("live-repair-inputs.sha256"),
                                      prefix: "live-repair/bin/") == expectedHashes,
                "Bazel input pins differ across stage manifests")
    for (name, pin) in bazelRepairPins {
        try require(expectedHashes[name] == pin.digest, "wrong installed-kit Bazel input: \(name)")
    }
    let device = try directoryDevice(root)
    for (name, limit) in bazelRepairAssets.sorted(by: { $0.key < $1.key }) {
        for dir in [inputs, share] {
            let actual = try bazelAssetHash(dir.appendingPathComponent(name), limit: limit, device: device)
            try require(actual == expectedHashes[name], "Bazel input differs from its pin: \(name)")
        }
    }
    let binary = expectedHashes["bazel-linux-arm64"]!, rootfs = expectedHashes["bazel-rootfs.tgz"]!
    for dir in [inputs, share] {
        let pins = try bounded(dir.appendingPathComponent("bazel-pins"), 130)
        try require(pins == Data("\(binary) \(rootfs)\n".utf8), "Bazel runtime pins disagree with stage")
    }
    return "bazel_sha=\(binary) rootfs_sha=\(rootfs)"
}

func verifyBazelRepairPrepare(_ rows: [String], boot: String, runtime: String) throws {
    let observed = try one(rows, "DUAL_BAZEL stage=prepare ")
    try require(observed == "DUAL_BAZEL stage=prepare boot=\(boot) \(runtime)",
                "Bazel prepare receipt differs from the sealed runtime")
}

/// The launcher owns this gate on the same queue that owns both VM instances.
final class Owner4Restart {
    private enum Step { case original, stopped, authorized, starting, started, published }
    private var step = Step.original
    private weak var oldMachine: AnyObject?
    private var originalAttachment: AnyObject?
    private weak var oldAttachment: AnyObject?
    private(set) var deadline: DispatchTime?
    private(set) var repaired = false
    private let recoverySeconds: Int

    init(bazel: Bool = false) {
        recoverySeconds = bazel ? bazelRepairRecoverySeconds : 68
    }

    var replacing: Bool { [.starting, .started, .published].contains(step) }
    var started: Bool { [.started, .published].contains(step) }
    var published: Bool { step == .published }

    func retainOriginalAttachment(_ attachment: AnyObject) throws {
        try require(step == .original && originalAttachment == nil, "unexpected owner4 attachment")
        originalAttachment = attachment
    }

    func stopped(_ machine: AnyObject) throws {
        try require(step == .original && originalAttachment != nil, "unexpected owner4 stop")
        oldMachine = machine
        oldAttachment = originalAttachment
        originalAttachment = nil
        step = .stopped
    }

    func observeDegraded(at now: DispatchTime = .now()) {
        if deadline == nil { deadline = now + .seconds(recoverySeconds) }
    }

    func authorize() throws {
        try require(step == .stopped && deadline != nil, "unexpected owner4 restart authorization")
        step = .authorized
    }

    func claim(drained: Bool, at now: DispatchTime = .now()) throws -> Bool {
        guard step == .authorized else { return false }
        try checkDeadline(at: now)
        guard oldMachine == nil && oldAttachment == nil && drained else { return false }
        // Consume before constructing attachments or attempting to start.
        step = .starting
        return true
    }

    func didStart() throws {
        try require(step == .starting, "unexpected owner4 start completion")
        step = .started
    }

    func publish() throws {
        try require(step == .started, "unexpected owner4 rejoined marker")
        step = .published
    }

    func finishRepair(at now: DispatchTime = .now()) throws {
        try require(published && !repaired, "unexpected owner4 repair completion")
        try checkDeadline(at: now)
        repaired = true
    }

    func checkDeadline(at now: DispatchTime = .now()) throws {
        if let deadline, !repaired {
            try require(now <= deadline, "\(recoverySeconds)s live-repair recovery deadline")
        }
    }
}

func selfTestOwner4Restart() throws {
    let now = DispatchTime(uptimeNanoseconds: 100)
    let restart = Owner4Restart()
    func refuses(_ action: () throws -> Void) throws {
        do { try action() } catch { return }
        throw Failure("owner4 restart gate accepted an invalid transition")
    }

    try refuses { try restart.authorize() }
    try refuses { try restart.didStart() }
    try refuses { try restart.finishRepair(at: now) }
    var original: NSObject? = NSObject()
    var attachment: NSObject? = NSObject()
    try refuses { try restart.stopped(original!) }
    try restart.retainOriginalAttachment(attachment!)
    try restart.stopped(original!)
    try refuses { try restart.authorize() }
    restart.observeDegraded(at: now)
    try restart.authorize()
    try refuses { try restart.authorize() }
    try require(try !restart.claim(drained: true, at: now), "owner4 disk still held by old VM")
    original = nil
    try require(try !restart.claim(drained: true, at: now), "owner4 disk attachment still retained")
    attachment = nil
    try require(try !restart.claim(drained: false, at: now), "owner4 old console is not drained")
    try require(try restart.claim(drained: true, at: now), "owner4 restart was not issued")
    try require(try !restart.claim(drained: true, at: now), "owner4 restart issued twice")
    try refuses { try restart.authorize() }
    try refuses { try restart.publish() }
    try restart.didStart()
    try restart.publish()
    try refuses { try restart.publish() }
    try restart.finishRepair(at: now + 68)
    try restart.checkDeadline(at: now + 69)
    try require(try !restart.claim(drained: true, at: now + 69), "completed owner4 restart issued twice")

    let expired = Owner4Restart()
    let machine = NSObject()
    try expired.retainOriginalAttachment(NSObject())
    try expired.stopped(machine)
    expired.observeDegraded(at: now)
    expired.observeDegraded(at: now + 1)
    try expired.authorize()
    try refuses { _ = try expired.claim(drained: true, at: now + .seconds(68) + .milliseconds(1)) }

    let pilot = Owner4Restart(bazel: true)
    pilot.observeDegraded(at: now)
    try pilot.checkDeadline(at: now + 193)
    try refuses { try pilot.checkDeadline(at: now + .seconds(193) + .milliseconds(1)) }
}
