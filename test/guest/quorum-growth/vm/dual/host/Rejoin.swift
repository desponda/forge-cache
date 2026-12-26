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

/// The launcher owns this gate on the same queue that owns both VM instances.
final class Owner4Restart {
    private enum Step { case original, stopped, authorized, starting, started, published }
    private var step = Step.original
    private weak var oldMachine: AnyObject?
    private var originalAttachment: AnyObject?
    private weak var oldAttachment: AnyObject?
    private(set) var deadline: DispatchTime?
    private(set) var repaired = false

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
        if deadline == nil { deadline = now + 68 }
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
            try require(now <= deadline, "68s live-repair recovery deadline")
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
}
