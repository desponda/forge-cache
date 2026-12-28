import Darwin
import Foundation
import Virtualization

enum Phase: String {
    case fresh, reopen, restored, steady
}

enum Mode: String {
    case base, fleet = "--fleet", rolling = "--rolling", bazel = "--bazel", live = "--bazel-live"
    var client: Bool { self == .bazel || self == .live }
    func allows(_ phase: Phase) -> Bool {
        switch phase {
        case .fresh, .reopen: true
        case .restored: client
        case .steady: self == .rolling || self == .live
        }
    }
}

private let markers = ["members", "go", "ac0-cut", "routes-closed", "finish"]

private struct Guest {
    let vm: VZVirtualMachine
    let serial: SerialCapture
    var boot: String?
    var pin: String?
    var layout: String?
    var closed = false
    var done = false
    var exited = false
    var stopped = false
}

final class Lab: NSObject, VZVirtualMachineDelegate {
    private let phase: Phase
    private let mode: Mode
    private let bin: URL
    private let disks: [URL]
    private let ids: [String]
    private let slots: [Int]
    private let lock: FileHandle
    private let lan: LAN
    private let fleet: Fleet?
    private let bazel: BazelEvidence?
    private let live: LiveProgress?
    private let rotation: Rotation?
    private let steady: SteadyEvidence?
    private let lost: Int?
    private var observer: Int? { mode.client ? slots.firstIndex(of: 7) : nil }
    private var guests: [Guest] = []
    private let start = DispatchTime.now()
    private var members = false
    private var go = false
    private var checked = false
    private var cutting = false
    private var cut = false
    private var routesClosed = false
    private var degraded = false
    private var finish = false
    private var failed = false
    private var signals: [DispatchSourceSignal] = []

    init(root input: URL, phase: Phase, mode: Mode) throws {
        try require(mode.allows(phase), "phase is incompatible with lab mode")
        try directory(input)
        let root = input.resolvingSymlinksInPath()
        let descriptor = open(root.path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)
        guard descriptor >= 0 else { throw systemFailure("open lab directory") }
        let guardFile = FileHandle(fileDescriptor: descriptor, closeOnDealloc: true)
        guard flock(descriptor, LOCK_EX | LOCK_NB) == 0 else {
            throw systemFailure("lock lab directory")
        }
        lock = guardFile
        self.phase = phase
        self.mode = mode
        fleet = mode == .base || mode == .bazel ? nil : Fleet(phase: phase)
        bazel = mode == .bazel ? BazelEvidence(phase: phase) : nil
        live = mode == .live ? LiveProgress(phase) : nil
        rotation = mode == .rolling ? Rotation(phase: phase) : nil
        let slots = phase == .steady && mode == .rolling ? SteadyEvidence.slots
            : Array(1...(mode == .live ? 9 : (mode == .base ? 6 : 7)))
        self.slots = slots
        let lostSlot = mode.client || mode == .rolling ? 3 : 5
        lost = phase == .reopen && mode != .fleet ? slots.firstIndex(of: lostSlot) : nil
        let run = root.appendingPathComponent(phase.rawValue)
        let bin = run.appendingPathComponent("bin")
        self.bin = bin
        try directory(run)
        try directory(bin)
        let steady = phase == .steady && mode == .rolling ? try SteadyEvidence(root: root, bin: bin) : nil
        self.steady = steady
        if steady != nil { try absent(run.appendingPathComponent("node3.log")) }
        let kernel = root.appendingPathComponent("Image")
        let initrd = root.appendingPathComponent("initrd")
        try regular(kernel, limit: 256 << 20)
        try regular(initrd, limit: 256 << 20)
        for name in ["run.sh", "probe.sh", "relay", "forge-service", "quorum-probe"] {
            try regular(bin.appendingPathComponent(name), limit: 128 << 20,
                        executable: !name.hasSuffix(".sh"))
        }
        for name in markers { try absent(bin.appendingPathComponent(name)) }
        if mode.client {
            try absent(bin.appendingPathComponent("cas0-cut"))
            for name in ["rootfs.tgz", "bazel", "client.sh", "bootstrap.sh", "bazel-run.sh", "fixture.sh", "BUILD.bazel"] {
                try regular(bin.appendingPathComponent(name), limit: 128 << 20)
            }
        }
        if mode == .live {
            for name in ["fleet.sh", "live.sh"] {
                try regular(bin.appendingPathComponent(name), limit: 128 << 10)
            }
            for name in ["candidates", "roots"] { try absent(bin.appendingPathComponent(name)) }
        }
        if mode == .fleet || mode == .rolling {
            try regular(bin.appendingPathComponent("fleet.sh"), limit: 128 << 10)
            for name in Fleet.markers { try absent(bin.appendingPathComponent(name)) }
        }
        if mode == .rolling {
            try regular(bin.appendingPathComponent("rolling.sh"), limit: 128 << 10)
            for name in Rotation.markers { try absent(bin.appendingPathComponent(name)) }
        }

        let images = root.appendingPathComponent("images")
        try directory(images)
        var diskPaths: [URL] = []
        var diskIDs: [String] = []
        for slot in slots {
            let node = images.appendingPathComponent("node\(slot)")
            try directory(node)
            let disk = node.appendingPathComponent("disk.img")
            diskPaths.append(disk)
            let id = try diskID(disk)
            try steady?.checkDisk(id, slot: slot)
            diskIDs.append(id)
            try absent(run.appendingPathComponent("node\(slot).log"))
        }
        try require(Set(diskIDs).count == slots.count, "disk images must be distinct")
        disks = diskPaths
        ids = diskIDs

        let sockets = try slots.map { _ in try nicPair() }
        lan = LAN(sockets.map(\.bridge), slots: slots)
        super.init()
        for (index, disk) in diskPaths.enumerated() {
            let slot = slots[index]
            let serial = try SerialCapture(run.appendingPathComponent("node\(slot).log"))
            let config = VZVirtualMachineConfiguration()
            let client = mode.client && slot == 7
            config.cpuCount = client || slot <= 2 ? 2 : 1
            let mib = mode == .live ? (client ? 2560 : (slot <= 2 ? 768 : 448))
                : (client ? 3072 : (slot <= 2 ? 1024 : 640))
            config.memorySize = UInt64(mib) << 20
            let loader = VZLinuxBootLoader(kernelURL: kernel)
            loader.initialRamdiskURL = initrd
            loader.commandLine = "console=hvc0 quiet rdinit=/forge-init panic=0 forgeid=\(slot) forgephase=\(phase.rawValue)"
            switch mode {
            case .base: break
            case .fleet: loader.commandLine += " forgefleet=1"
            case .rolling: loader.commandLine += " forgefleet=2"
            case .bazel: loader.commandLine += " forgebazel=1"
            case .live: loader.commandLine += " forgebazel=2"
            }
            config.bootLoader = loader
            config.entropyDevices = [VZVirtioEntropyDeviceConfiguration()]
            let share = VZVirtioFileSystemDeviceConfiguration(tag: "tests")
            share.share = VZSingleDirectoryShare(directory: VZSharedDirectory(url: bin, readOnly: true))
            config.directorySharingDevices = [share]

            let console = VZVirtioConsoleDeviceSerialPortConfiguration()
            console.attachment = VZFileHandleSerialPortAttachment(
                fileHandleForReading: nil, fileHandleForWriting: serial.writer)
            config.serialPorts = [console]
            let nic = VZVirtioNetworkDeviceConfiguration()
            let mac = guestMAC(slot).map { String(format: "%02x", $0) }.joined(separator: ":")
            guard let address = VZMACAddress(string: mac) else { throw Failure("invalid lab MAC") }
            nic.macAddress = address
            nic.attachment = VZFileHandleNetworkDeviceAttachment(fileHandle: sockets[index].guest)
            config.networkDevices = [nic]
            let attachment = try VZDiskImageStorageDeviceAttachment(
                url: disk, readOnly: false, cachingMode: .uncached, synchronizationMode: .full)
            try require(try diskID(attachment.url) == ids[index], "disk identity changed at attachment")
            config.storageDevices = [VZVirtioBlockDeviceConfiguration(attachment: attachment)]
            try config.validate()
            let vm = VZVirtualMachine(configuration: config)
            vm.delegate = self
            guests.append(Guest(vm: vm, serial: serial))
        }
    }

    func run() {
        event("HOST_PHASE phase=\(phase.rawValue)")
        for (slot, id) in zip(slots, ids) { event("HOST_DISK slot=\(slot) id=\(id)") }
        for number in [SIGINT, SIGTERM] {
            signal(number, SIG_IGN)
            let source = DispatchSource.makeSignalSource(signal: number, queue: .main)
            source.setEventHandler { self.fail(Failure("signal \(number)"), status: 128 + number) }
            signals.append(source)
            source.activate()
        }
        DispatchQueue.main.asyncAfter(deadline: .now() + 250) {
            self.fail(Failure("phase exceeded 250 seconds"), status: 124)
        }
        for (slot, guest) in zip(slots, guests) {
            guest.vm.start { result in
                switch result {
                case .success:
                    if self.failed && guest.vm.canStop { guest.vm.stop { _ in } }
                case .failure(let error):
                    self.fail(Failure("slot \(slot) failed to start: \(error)"))
                }
            }
        }
        monitor()
    }

    private func event(_ text: String) {
        let ms = (DispatchTime.now().uptimeNanoseconds - start.uptimeNanoseconds) / 1_000_000
        print("\(text) ms=\(ms)")
        fflush(stdout)
    }

    private func mark(_ name: String, _ bytes: Data = Data()) throws {
        try steady?.checkMarker(name, bytes)
        try publish(bin.appendingPathComponent(name), bytes)
        event("HOST_MARK name=\(name)")
    }

    private func field(_ field: Substring, _ prefix: String) -> String? {
        field.hasPrefix(prefix) ? String(field.dropFirst(prefix.count)) : nil
    }

    private func hex(_ text: String?) -> Bool {
        guard let text else { return false }
        return text.utf8.count == 64 && text.utf8.allSatisfy { (48...57).contains($0) || (97...102).contains($0) }
    }

    private func observe(_ line: String, _ index: Int) throws {
        let slot = slots[index]
        if line.hasPrefix("FORGE_VM_EXIT") {
            try require(line == "FORGE_VM_EXIT=0" && finish && guests[index].done
                        && !guests[index].exited && !(cut && index == lost),
                        "slot \(slot) invalid guest exit: \(line)")
            guests[index].exited = true
            return
        }
        let fields = line.split(separator: " ", omittingEmptySubsequences: false)
        let kinds = ["DLAB_BOOT", "DLAB_PIN", "DLAB_READY", "DLAB_CHECKED",
                     "DLAB_CLOSED", "DLAB_DEGRADED", "DLAB_DONE"]
        guard let first = fields.first else { return }
        let kind = String(first)
        let receipt = kind == "DLAB_BAZEL"
        let liveEvent = live != nil && (kind == "DLAB_LIVE" || kind == "DLAB_LIVE_VERIFIED")
        let enrollment = kind == "DLAB_ROOT" || kind == "DLAB_BOUND"
        let fleetTag = fleet != nil && ((rotation == nil && live == nil) || enrollment) ? Fleet.tags[kind] : nil
        let fleetEvent = fleetTag != nil || (fleet != nil && rotation == nil && live == nil && Fleet.bare.contains(kind))
        let rotationTag = rotation != nil ? Rotation.tags[kind] : nil
        let rotationEvent = rotationTag != nil || (rotation != nil && Rotation.bare.contains(kind))
        let probe = rotation != nil && kind == "DLAB_PROBE"
        guard receipt || liveEvent || kinds.contains(kind) || fleetEvent || rotationEvent || probe else {
            if rotation != nil || live != nil { throw Failure("unexpected rolling serial event from slot \(slot)") }
            return
        }
        let tagged = kind == "DLAB_PIN" || kind == "DLAB_READY" || fleetTag != nil || rotationTag != nil
        let count = receipt ? (live == nil ? 7 : 8) : (probe ? 12 : (tagged ? 5 : 4))
        let expectedCount = liveEvent ? (kind == "DLAB_LIVE" ? 7 : 5) : count
        guard fields.count == expectedCount,
              fields[1] == "slot=\(slot)",
              let boot = field(fields[2], "boot="),
              UUID(uuidString: boot)?.uuidString.lowercased() == boot,
              fields[3] == "phase=\(phase.rawValue)" else {
            throw Failure("slot \(slot) malformed \(kind)")
        }
        if kind == "DLAB_BOOT" {
            try require(guests[index].boot == nil && !guests.contains { $0.boot == boot },
                        "duplicate guest boot")
            guests[index].boot = boot
            return
        }
        try require(guests[index].boot == boot && !guests[index].exited
                    && !(cut && index == lost), "unexpected lifecycle evidence from slot \(slot)")
        if receipt {
            try require(observer == index && go && !finish, "unexpected Bazel evidence")
            if let live {
                try live.build(fields[4...].map(String.init), routesClosed: routesClosed, mark: mark)
            } else if let bazel {
                try bazel.observe(fields[4...], checked: checked, routesClosed: routesClosed)
            } else { throw Failure("unexpected Bazel receipt") }
            return
        }
        if liveEvent, let live {
            try require(go && !finish, "rolling event outside serving window")
            try live.observe(fields[4...].map(String.init), edge: slot - 1, mark: mark)
            return
        }
        if let rotation, rotationEvent {
            try rotation.observe(kind, from: slot - 1, json: rotationTag.flatMap { field(fields[4], $0) },
                                 go: go, mark: mark)
            return
        }
        if let rotation, probe {
            try rotation.observeProbe(fields[4...].joined(separator: " "), from: slot - 1)
            return
        }
        if let fleet, fleetEvent {
            let value = fleetTag.flatMap { field(fields[4], $0) }
            if kind == "DLAB_BOUND" {
                try rotation?.checkBinding(value, roots: fleet.roots)
                if let live {
                    let caps = [3, 4, 8, 9].compactMap(pin(at:))
                    let actions = [5, 6].compactMap(pin(at:))
                    let roots = fleet.roots.compactMap { $0 }
                    try require(caps.count == 4 && actions.count == 2 && roots.count == 2, "missing live pins")
                    let roster = LiveRoster(cas: caps, actions: actions, roots: roots)
                    try require(value == roster.fleet, "foreign live binding")
                    live.roster = roster
                }
            }
            try fleet.observe(kind, slot - 1, value: value,
                              members: members, layout: guests[index].layout, go: go,
                              mark: { try self.mark($0, $1) })
            return
        }
        switch kind {
        case "DLAB_PIN":
            let pin = field(fields[4], "pin=")
            try require(slot >= 3 && index != observer && !members && guests[index].pin == nil
                        && hex(pin) && (fleet == nil || pin != String(repeating: "0", count: 64))
                        && (steady == nil || pin != steady?.retiredPin)
                        && !guests.contains { $0.pin == pin }, "invalid storage pin")
            guests[index].pin = pin
        case "DLAB_READY":
            let layout = field(fields[4], "layout=")
            try rotation?.checkLayout(layout)
            if let live {
                // Non-edge guests can announce readiness before enrollment.
                if let roster = live.roster { try require(roster.layout == layout, "foreign live layout") }
            }
            try require(members && guests[index].layout == nil && hex(layout)
                        && (fleet?.ready(slot - 1) ?? true)
                        && guests.allSatisfy { $0.layout == nil || $0.layout == layout },
                        "invalid or different layout at slot \(slot)")
            guests[index].layout = layout
        case "DLAB_CHECKED":
            try require((observer ?? 0) == index && go && !checked
                        && (phase != .steady || live != nil)
                        && (rotation != nil || live != nil || (fleet?.allActive ?? true)),
                        "unexpected healthy probe")
            try bazel?.requireBatch(degraded: false)
            try rotation?.finishProbes()
            if let live {
                try require(live.batches.count == (phase == .steady ? 2 : 1), "missing initial client receipt")
                if phase == .restored { try live.begin(1, mark) }
            }
            checked = true
        case "DLAB_CLOSED":
            try require(slot <= 2 && cut && !guests[index].closed, "unexpected relay closure")
            guests[index].closed = true
        case "DLAB_DEGRADED":
            try require((observer ?? 0) == index && routesClosed && !degraded, "unexpected degraded probe")
            try bazel?.requireBatch(degraded: true)
            if let live { try require(live.complete, "missing outage receipt") }
            try rotation?.finishProbes()
            degraded = true
            try rotation?.substitute(mark: mark)
        case "DLAB_DONE":
            try require(finish && !guests[index].done, "unexpected completion from slot \(slot)")
            guests[index].done = true
        default:
            throw Failure("unhandled lifecycle event")
        }
    }

    private func pin(at slot: Int) -> String? {
        slots.firstIndex(of: slot).flatMap { guests[$0].pin }
    }

    private func advance() throws {
        if !members, let cas0 = steady?.retiredPin ?? pin(at: 3), let cas1 = pin(at: 4),
           let ac0 = pin(at: 5), let ac1 = pin(at: 6) {
            if live != nil {
                guard let first = pin(at: 8), let second = pin(at: 9) else { return }
                try mark("candidates", Data("19103=\(first)\n19104=\(second)\n".utf8))
            } else if fleet != nil {
                guard let candidate = pin(at: 7) else { return }
                rotation?.configure(cas0: cas0, cas1: cas1, ac0: ac0, ac1: ac1, candidate: candidate)
                try mark("candidate", Data("19103=\(candidate)\n".utf8))
            }
            try mark("members", Data("19101=\(cas0),19102=\(cas1)\n19201=\(ac0),19202=\(ac1)\n".utf8))
            members = true
        }
        if !go && guests.allSatisfy({ $0.layout != nil }) {
            try mark("go")
            go = true
        }
        if checked && !cutting, let lost {
            try forceStopOwner(at: lost)
        }
        if cut && !routesClosed && guests[0].closed && guests[1].closed {
            try rotation?.beginProbes(.down)
            try mark("routes-closed")
            routesClosed = true
        }
        let complete: Bool
        if let live {
            complete = live.complete && checked && (phase != .reopen || degraded)
        } else if phase == .steady || (phase == .reopen && rotation != nil) {
            complete = rotation?.restored == true
        } else if phase == .fresh || phase == .restored || mode == .fleet {
            complete = checked
        } else {
            complete = degraded
        }
        if !finish && complete {
            try mark("finish")
            finish = true
        }
    }

    private func forceStopOwner(at lost: Int) throws {
        let vm = guests[lost].vm
        let slot = slots[lost]
        let cutMarker = rotation != nil || mode.client ? "cas0-cut" : "ac0-cut"
        try require(vm.canStop && vm.state == .running && !guests[lost].stopped,
                    "slot \(slot) is not running at the cut")
        cutting = true
        event("HOST_CUT_REQUEST slot=\(slot)")
        lan.exclude(lost)
        vm.stop { error in
            guard !self.failed else { return }
            do {
                if let error { throw error }
                try require(vm.state == .stopped, "slot \(slot) did not stop")
                self.guests[lost].stopped = true
                self.event("HOST_CUT_CONFIRMED slot=\(slot)")
                try self.mark(cutMarker)
                self.cut = true
            } catch { self.fail(error) }
        }
        DispatchQueue.main.asyncAfter(deadline: .now() + 8) {
            if !self.cut { self.fail(Failure("slot \(slot) force-stop deadline"), status: 124) }
        }
    }

    private func monitor() {
        guard !failed else { return }
        do {
            for index in guests.indices {
                let serial = guests[index].serial
                if guests[index].stopped { try serial.closeWriter() }
                try serial.poll { try self.observe($0, index) }
                if guests[index].stopped && serial.drained && !(cut && index == lost) {
                    try require(guests[index].done && guests[index].exited && !serial.partialProtocolLine,
                                "slot \(slots[index]) stopped without clean completion")
                }
            }
            try advance()
            if finish && guests.allSatisfy({ $0.stopped && $0.serial.drained }) {
                try require(try disks.map(diskID) == ids, "lab disk identity changed")
                let traffic = lan.counts()
                event("HOST_LAN sent=\(traffic.sent) drops=\(traffic.drops) retries=\(traffic.retries)")
                try require(traffic.sent > 0 && traffic.drops == 0, "private LAN dropped frames")
                event("HOST_COMPLETE phase=\(phase.rawValue)")
                exit(0)
            }
            DispatchQueue.main.asyncAfter(deadline: .now() + .milliseconds(50), execute: monitor)
        } catch { fail(error) }
    }

    func guestDidStop(_ vm: VZVirtualMachine) {
        guard !failed, let index = guests.firstIndex(where: { $0.vm === vm }) else { return }
        if cutting && index == lost { return } // only the stop completion confirms the cut
        guard finish else { fail(Failure("slot \(slots[index]) stopped before finish")); return }
        guests[index].stopped = true
        lan.exclude(index)
    }

    func virtualMachine(_ vm: VZVirtualMachine, didStopWithError error: Error) {
        fail(error)
    }

    private func fail(_ error: Error, status: Int32 = 1) {
        guard !failed else { return }
        failed = true
        FileHandle.standardError.write(Data("disposable guest launcher: \(error)\n".utf8))
        for guest in guests where guest.vm.canStop { guest.vm.stop { _ in } }
        DispatchQueue.main.asyncAfter(deadline: .now() + 5) {
            for guest in self.guests { try? guest.serial.poll { _ in } }
            exit(status)
        }
    }
}

do {
    umask(0o077)
    let args = CommandLine.arguments
    let mode = args.count == 4 ? Mode(rawValue: args[3]) : .base
    if args == [args[0], "--live-self-test"] {
        try testLiveProgress()
        print("FORGE_DISPOSABLE_LIVE_CONTROLS_PASS")
        exit(0)
    }
    if args.count == 3 && args[1] == "--verify-live" {
        try verifyLive(URL(fileURLWithPath: args[2], isDirectory: true))
        exit(0)
    }
    guard (3...4).contains(args.count), let mode, (args.count == 3 || mode != .base),
          let phase = Phase(rawValue: args[2]), mode.allows(phase) else {
        throw Failure("usage: host LAB fresh|reopen|restored|steady [--fleet|--rolling|--bazel|--bazel-live]")
    }
    let lab = try Lab(root: URL(fileURLWithPath: args[1], isDirectory: true), phase: phase, mode: mode)
    lab.run()
    dispatchMain()
} catch {
    FileHandle.standardError.write(Data("disposable guest launcher: \(error)\n".utf8))
    exit(1)
}
