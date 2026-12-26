import Darwin
import Foundation
import Virtualization

let topology = [[1, 2, 3, 4], [1, 5, 6, 7], [1, 8, 9, 10], [1, 11, 12]]

func mac(_ net: Int, _ slot: Int) -> [UInt8] {
    [2, 70, 67, 0, UInt8(slot), UInt8(slot == 1 || net == 3 ? net : slot - 2)]
}

final class LAN {
    let queue = DispatchQueue(label: "dual-isolated-lan")
    let peers: [Int]
    let addresses: [[UInt8]]
    private var endpoints: [FileHandle]
    private var sources = [DispatchSourceRead]()
    private var epochs: [Int]
    var excluded = Set<Int>()
    var sent = 0, drops = 0, retries = 0, isolated = 0

    init(net: Int, peers: [Int], endpoints: [FileHandle]) {
        self.peers = peers
        self.endpoints = endpoints
        addresses = peers.map { mac(net, $0) }
        epochs = Array(repeating: 0, count: peers.count)
        // Populate before activating sources so each callback can use its index.
        sources = endpoints.indices.map { makeSource($0) }
        for source in sources { source.resume() }
    }

    func replaceExcludedEndpoint(slot: Int, with handle: FileHandle) throws {
        try queue.sync {
            guard let ingress = peers.firstIndex(of: slot), excluded.contains(slot), epochs[ingress] == 0 else {
                throw Failure("owner4 LAN endpoint is not fenced for its sole restart")
            }
            // On the LAN queue no previous handler is running. A queued
            // old callback must pass the epoch check before touching its FD.
            epochs[ingress] += 1
            sources[ingress].cancel()
            endpoints[ingress] = handle
            sources[ingress] = makeSource(ingress)
            sources[ingress].resume()
        }
    }

    private func makeSource(_ ingress: Int) -> DispatchSourceRead {
        let handle = endpoints[ingress]
        let fd = handle.fileDescriptor
        let epoch = epochs[ingress]
        let source = DispatchSource.makeReadSource(fileDescriptor: fd, queue: queue)
        // Dispatch owns the descriptor lifetime until cancellation completes.
        source.setCancelHandler { withExtendedLifetime(handle) {} }
        source.setEventHandler { [weak self] in
            guard let self, self.epochs[ingress] == epoch else { return }
            self.forward(ingress: ingress, fd: fd)
        }
        return source
    }

    private func forward(ingress: Int, fd: Int32) {
        var frame = [UInt8](repeating: 0, count: 8192)
        for _ in 0..<32 {
            let n = recv(fd, &frame, frame.count, MSG_DONTWAIT)
            if n < 0 {
                if ![EAGAIN, EWOULDBLOCK, EINTR].contains(errno) {
                    if !excluded.contains(peers[ingress]) { drops += 1 }
                    sources[ingress].cancel()
                }
                return
            }
            guard n >= 14 && n < frame.count else { drops += 1; return }
            if excluded.contains(peers[ingress]) { isolated += 1; continue }
            guard frame[6..<12].elementsEqual(addresses[ingress]) else { drops += 1; continue }
            let multicast = frame[0] & 1 == 1
            let target = addresses.firstIndex { frame[0..<6].elementsEqual($0) }
            if !multicast && target == nil { drops += 1; continue }
            for i in peers.indices where i != ingress && (multicast || target == i) {
                if excluded.contains(peers[i]) { isolated += 1; continue }
                for attempt in 0...20 {
                    if send(endpoints[i].fileDescriptor, &frame, n, MSG_DONTWAIT) == n {
                        sent += 1
                        break
                    }
                    if attempt == 20 || ![EAGAIN, EWOULDBLOCK, ENOBUFS, EINTR].contains(errno) {
                        drops += 1
                        break
                    }
                    retries += 1
                    usleep(50)
                }
            }
        }
    }
}

private func nicPair() throws -> (guest: FileHandle, host: FileHandle) {
    var pair: [Int32] = [-1, -1]
    guard socketpair(AF_UNIX, SOCK_DGRAM, 0, &pair) == 0 else { throw systemFailure("private NIC") }
    let guest = FileHandle(fileDescriptor: pair[0], closeOnDealloc: true)
    let host = FileHandle(fileDescriptor: pair[1], closeOnDealloc: true)
    for fd in pair {
        guard fcntl(fd, F_SETFD, FD_CLOEXEC) == 0 else { throw systemFailure("private NIC close-on-exec") }
        var size: Int32 = 512 << 10
        for name in [SO_RCVBUF, SO_SNDBUF] {
            guard setsockopt(fd, SOL_SOCKET, name, &size, socklen_t(MemoryLayout<Int32>.size)) == 0 else {
                throw systemFailure("private NIC buffer")
            }
        }
    }
    return (guest, host)
}

func directoryDevice(_ url: URL) throws -> UInt32 {
    var info = stat()
    guard lstat(url.path, &info) == 0, info.st_mode & S_IFMT == S_IFDIR else {
        throw Failure("expected real trial directory at \(url.path)")
    }
    return UInt32(bitPattern: info.st_dev)
}

private func absent(_ url: URL) throws {
    var info = stat()
    try require(lstat(url.path, &info) != 0 && errno == ENOENT, "stale or inaccessible \(url.path)")
}

private func checkLargeSpace(_ root: URL, minimum: UInt64) throws {
    var fs = statfs()
    guard statfs(root.path, &fs) == 0, fs.f_bsize > 0 else { throw systemFailure("trial space") }
    let block = UInt64(fs.f_bsize)
    try require(fs.f_bavail >= (minimum + block - 1) / block, "insufficient free trial space (requires \(minimum) bytes)")
}

func largeGuestLogs(_ dir: URL, phase: String) throws -> [GuestConsole] {
    try (1...slots).map { slot in
        let data = try bounded(dir.appendingPathComponent("node\(slot).log"))
        let console = try PendingConsole(data)
        try require(console.complete || (["live-loss", "live-repair"].contains(phase) && slot == owner4GuestSlot),
                    "truncated large console at slot \(slot)")
        let boot = try words(required(console.lines, "DUAL_BOOT "))
        try require(boot.count == 3 && boot["slot"] == String(slot) && boot["phase"] == phase &&
                    bootID(boot["boot"] ?? ""), "invalid large boot at slot \(slot)")
        return GuestConsole(rows: console.lines, boot: boot["boot"]!, digest: sha(data))
    }
}

private func previousLargePhase(_ root: URL, disks: [String]) throws -> (String, Set<String>) {
    let previous = try largeLaunch(root, phase: "fresh")
    try require(previous.disks == disks, "fresh large host receipt or disk identity differs")
    return (sha(previous.bootstrap), previous.boots)
}

final class Launcher: NSObject, VZVirtualMachineDelegate {
    let root: URL, phase: String, dir: URL
    let disks: [URL], ids: [String]
    let large: Bool
    let originalDisk: (URL, String)?
    let recovery: RecoveryCut?
    let liveLoss: RecoveryCut?
    let restart: Owner4Restart?
    let bazelRuntime: String?
    var bazelRepair: Bool { bazelRuntime != nil }
    var rejoinCapture: SerialCapture?
    var stoppedOwner4Digest: String?
    var spaceCheck = DispatchTime.now()
    let start = DispatchTime.now()
    var networks = [LAN](), guests = [VZVirtualMachine?](), captures = [SerialCapture]()
    var started = Set<Int>(), stopped = Set<Int>()
    var evidence: Evidence
    var cut = false, failing = false
    var drainDeadline: DispatchTime?
    var detached = false

    init(root: URL, phase: String, large: Bool = false) throws {
        self.root = root
        self.phase = phase
        self.large = large
        dir = root.appendingPathComponent(phase, isDirectory: true)
        if phase != "live-repair" {
            try validateBazelRepairShares(root)
        }
        let setting = Data("\(phase)\n".utf8)
        try require(try bounded(dir.appendingPathComponent("bin/settings"), setting.count) == setting,
                    "phase setting mismatch")
        let profile = root.appendingPathComponent("inputs/profile")
        let phaseProfile = dir.appendingPathComponent("bin/profile")
        if large {
            let selector = Data("\(sharedLargeProfile)\n".utf8)
            let device = try directoryDevice(root)
            for path in ["inputs", "fresh", "reopen", "fresh/bin", "reopen/bin", "fresh/images"] +
                (1...slots).map({ "fresh/images/node\($0)" }) {
                try require(try directoryDevice(root.appendingPathComponent(path)) == device,
                            "trial directory crosses a filesystem at \(path)")
            }
            try require(try bounded(profile, selector.count) == selector, "invalid large selector")
            for bootPhase in ["fresh", "reopen"] {
                let share = root.appendingPathComponent("\(bootPhase)/bin")
                try require(try bounded(share.appendingPathComponent("profile"), selector.count) == selector,
                            "large selector differs across shares")
                try absent(share.appendingPathComponent("outage-mode"))
                for input in ["control-large.sh", "spool.sh"] {
                    try require(try !bounded(share.appendingPathComponent(input), 16384).isEmpty,
                                "missing large guest input \(input)")
                }
            }
            try require(ProcessInfo.processInfo.physicalMemory >= 16 << 30,
                        "shared-large guest run requires at least 16 GiB host RAM")
            try checkLargeSpace(root, minimum: phase == "fresh" ? 7 << 29 : 1 << 30)
        } else {
            try absent(profile)
            try absent(phaseProfile)
            try require(try bounded(dir.appendingPathComponent("bin/outage-mode"), 0).isEmpty, "missing outage marker")
        }
        if phase == "disk-loss" {
            try require(large, "disk-loss requires shared large")
            try validateDiskLossStage(root)
        }
        if phase == "live-loss" {
            try require(large, "live-loss requires shared large")
            try validateLiveLossStage(root)
            try absent(root.appendingPathComponent("inputs/disk-loss-plan"))
        }
        if phase == "live-repair" {
            try require(large, "live-repair requires shared large")
            try validateLiveRepairStage(root)
            for name in ["disk-loss-plan", "live-loss-plan"] {
                try absent(root.appendingPathComponent("inputs/\(name)"))
                try absent(dir.appendingPathComponent("bin/\(name)"))
            }
            try absent(dir.appendingPathComponent(owner4RejoinLog))
            bazelRuntime = try verifiedBazelRepairRuntime(root)
        } else {
            bazelRuntime = nil
        }
        let bazel = bazelRuntime != nil
        restart = phase == "live-repair" ? Owner4Restart(bazel: bazel) : nil
        let marks = ["live-loss", "live-repair"].contains(phase) ? liveLossMarks : []
        let rejoinMarks = restart == nil ? [] : owner4RejoinMarks + ["owner4-restart-boot"]
        let markers = (freshMarks + marks + rejoinMarks).filter { !$0.hasPrefix("@") }
            + ["catalog.conf", "host.log"] + (phase == "disk-loss" ? diskLossMarks + ["recovery-pins"] : [])
        for marker in Set(markers) {
            let url = marker == "host.log" ? dir.appendingPathComponent(marker) : dir.appendingPathComponent("bin/\(marker)")
            try absent(url)
        }
        var images = (1...slots).map { root.appendingPathComponent("fresh/images/node\($0)/disk.img") }
        let originalIDs = try images.map(diskID)
        if phase == "disk-loss" {
            originalDisk = (images[4], originalIDs[4])
            images[4] = root.appendingPathComponent("disk-loss/images/node5/disk.img")
        } else {
            originalDisk = nil
        }
        disks = images
        ids = try images.map(diskID)
        if phase == "disk-loss" {
            try require(!originalIDs.contains(ids[4]), "candidate reuses an original volume")
        }
        try require(Set(ids).count == slots, "disk attachment reused")
        if large {
            let device = try directoryDevice(root)
            try require(ids.allSatisfy { $0.hasPrefix("\(device):") }, "guest images cross the trial filesystem")
        }
        let pin: String?
        var previousBoots = Set<String>()
        recovery = phase == "disk-loss" ? try recoveryCut(root) : nil
        liveLoss = ["live-loss", "live-repair"].contains(phase) ? try recoveryCut(root) : nil
        if let prior = recovery ?? liveLoss {
            try require(prior.disks == originalIDs, "third phase differs from verified reopen disks")
            pin = sha(prior.bootstrap)
            previousBoots = prior.boots
        } else if phase == "reopen" && large {
            let previous = try previousLargePhase(root, disks: ids)
            pin = previous.0
            previousBoots = previous.1
        } else if phase == "reopen" {
            let previous = try verifyPhase(root, "fresh")
            try require(previous.disks == ids, "reopen does not use the fresh disks")
            pin = previous.pin
        } else { pin = nil }
        evidence = Evidence(phase: phase, expectedBootstrap: pin, large: large, previousBoots: previousBoots, recovery: recovery, liveLoss: liveLoss, bazel: bazel)
        super.init()
    }

    func event(_ line: String) {
        let ms = (DispatchTime.now().uptimeNanoseconds - start.uptimeNanoseconds) / 1_000_000
        print("\(line) ms=\(ms)")
        fflush(stdout)
    }

    func configure() throws {
        var handles: [Int: [FileHandle]] = [:]
        for (net, peers) in topology.enumerated() {
            var endpoints = [FileHandle]()
            for slot in peers {
                let pair = try nicPair()
                handles[slot, default: []].append(pair.guest)
                endpoints.append(pair.host)
            }
            networks.append(LAN(net: net, peers: peers, endpoints: endpoints))
        }

        for slot in 1...slots {
            let (vm, capture) = try makeGuest(slot: slot, handles: handles[slot, default: []], logName: "node\(slot).log")
            guests.append(vm)
            captures.append(capture)
        }
    }

    private func makeGuest(slot: Int, handles: [FileHandle], logName: String, rejoin: Bool = false) throws -> (VZVirtualMachine, SerialCapture) {
        try autoreleasepool {
            let cfg = VZVirtualMachineConfiguration()
            let routed = slot == 1 || slot >= 11
            cfg.cpuCount = routed ? 3 : 1
            let memory = large ? (routed ? 2048 : slot <= 7 ? 896 : 640) : (routed ? 1536 : 640)
            cfg.memorySize = UInt64(memory) << 20
            if bazelRepair && slot == 1 {
                cfg.cpuCount = bazelRepairControllerCPUs
                cfg.memorySize = UInt64(bazelRepairControllerMemoryMiB) << 20
            }
            let loader = VZLinuxBootLoader(kernelURL: root.appendingPathComponent("Image"))
            loader.initialRamdiskURL = root.appendingPathComponent("initrd")
            loader.commandLine = "console=hvc0 quiet rdinit=/forge-init panic=0 forgeid=\(slot) forgegroups=4"
            if rejoin { loader.commandLine += " forgeowner4rejoin=1" }
            cfg.bootLoader = loader
            cfg.entropyDevices = [VZVirtioEntropyDeviceConfiguration()]
            let share = VZVirtioFileSystemDeviceConfiguration(tag: "tests")
            share.share = VZSingleDirectoryShare(directory: VZSharedDirectory(url: dir.appendingPathComponent("bin"), readOnly: true))
            cfg.directorySharingDevices = [share]
            let log = dir.appendingPathComponent(logName)
            let fd = open(log.path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0o600)
            guard fd >= 0 else { throw systemFailure("create \(log.path)") }
            let capture = try SerialCapture(node: slot, output: FileHandle(fileDescriptor: fd, closeOnDealloc: true))
            let serial = VZVirtioConsoleDeviceSerialPortConfiguration()
            serial.attachment = VZFileHandleSerialPortAttachment(fileHandleForReading: nil, fileHandleForWriting: capture.writer)
            cfg.serialPorts = [serial]
            let nets = topology.indices.filter { topology[$0].contains(slot) }
            cfg.networkDevices = zip(nets, handles).map { net, fd in
                let nic = VZVirtioNetworkDeviceConfiguration()
                nic.macAddress = VZMACAddress(string: mac(net, slot).map { String(format: "%02x", $0) }.joined(separator: ":"))!
                nic.attachment = VZFileHandleNetworkDeviceAttachment(fileHandle: fd)
                return nic
            }
            let disk = try VZDiskImageStorageDeviceAttachment(url: disks[slot-1], readOnly: false,
                                                              cachingMode: .uncached, synchronizationMode: .full)
            try require(try diskID(disk.url) == ids[slot-1], "disk changed during attachment")
            cfg.storageDevices = [VZVirtioBlockDeviceConfiguration(attachment: disk)]
            try cfg.validate()
            let vm = VZVirtualMachine(configuration: cfg)
            vm.delegate = self
            if slot == owner4GuestSlot && !rejoin {
                try restart?.retainOriginalAttachment(disk)
            }
            return (vm, capture)
        }
    }

    func run() {
        event("HOST_PHASE phase=\(phase)")
        for (i, id) in ids.enumerated() { event("HOST_DISK slot=\(i+1) id=\(id)") }
        if recovery != nil {
            networks[1].queue.sync { _ = networks[1].excluded.insert(5) }
        }
        for index in guests.indices where recovery == nil || index != 4 {
            startGuest(index)
        }
        let duration = bazelRepair ? bazelRepairPhaseSeconds : restart == nil ? 310 : 240
        let deadlineBase = restart == nil ? DispatchTime.now() : start
        DispatchQueue.main.asyncAfter(deadline: deadlineBase + .seconds(duration)) {
            self.fail(Failure("\(duration)s phase deadline"), status: 124)
        }
        monitor()
    }

    private func startGuest(_ index: Int) {
        guard let vm = guests[index] else {
            fail(Failure("slot \(index+1) start without attached guest"))
            return
        }
        vm.start { result in
            switch result {
            case .success:
                self.started.insert(index)
                if index == owner4Index, let restart = self.restart, restart.replacing, !self.failing {
                    do { try restart.didStart() } catch { self.fail(error) }
                }
                if self.recovery != nil && index == 4 {
                    self.networks[1].queue.sync { _ = self.networks[1].excluded.remove(5) }
                }
                if self.failing && vm.canStop { vm.stop { _ in } }
            case .failure(let error): self.fail(Failure("slot \(index+1) start: \(error)"))
            }
        }
    }

    func fail(_ error: Error, status: Int32 = 1) {
        guard !failing else { return }
        failing = true
        FileHandle.standardError.write(Data("dual launcher: \(error)\n".utf8))
        for vm in guests.compactMap({ $0 }) where vm.canStop { vm.stop { _ in } }
        DispatchQueue.main.asyncAfter(deadline: .now() + 5) {
            for capture in self.captures { try? capture.poll() }
            try? self.rejoinCapture?.poll()
            exit(status)
        }
    }

    func virtualMachine(_ vm: VZVirtualMachine, didStopWithError error: Error) { fail(error) }

    func guestDidStop(_ vm: VZVirtualMachine) {
        guard !failing, let index = guests.firstIndex(where: { $0 === vm }) else { return }
        if cut && (liveLoss == nil ? index == 11 : index == owner4Index && restart?.replacing != true) { return }
        guard index == 0 || evidence.readyToStop else {
            fail(Failure("slot \(index+1) stopped before stop marker"))
            return
        }
        recordStop(index)
    }

    func recordStop(_ index: Int) {
        stopped.insert(index)
        if stopped.count == slots && drainDeadline == nil { drainDeadline = .now() + 5 }
    }

    func mark(_ name: String) throws {
        event("HOST_MARK name=\(name)")
        try Data().write(to: dir.appendingPathComponent("bin/\(name)"), options: .withoutOverwriting)
    }

    func forceStopB() throws {
        guard let vm = guests[11] else { throw Failure("missing router B") }
        try require(!cut && started.contains(11) && !stopped.contains(11) && vm.canStop,
                    "B is not a running force-stop target")
        cut = true
        event("HOST_CUT_REQUEST slot=12")
        networks[3].queue.sync { _ = networks[3].excluded.insert(12) }
        vm.stop { error in
            guard !self.failing else { return }
            do {
                if let error { throw error }
                try require(vm.state == .stopped, "B did not stop")
                try self.evidence.forceStopConfirmed()
                self.event("HOST_B_STOP slot=12 boot=\(self.evidence.boots[11])")
                self.recordStop(11)
                try self.mark("router-b-stopped")
            } catch { self.fail(error) }
        }
        DispatchQueue.main.asyncAfter(deadline: .now() + 8) {
            if !self.evidence.routerBStopped { self.fail(Failure("B force-stop deadline")) }
        }
    }

    func forceStopOwner4(warmSlot: Int, bytes: Int) throws {
        guard let vm = guests[owner4Index] else { throw Failure("missing owner4") }
        try require(liveLoss != nil && !cut && started.count == slots && stopped.isEmpty && vm.canStop,
                    "owner4 is not a live cut target with all peers running")
        cut = true
        let boot = evidence.boots[4], disk = ids[4]
        event("HOST_OWNER4_CUT_REQUEST slot=5 boot=\(boot) disk=\(disk) warm_slot=\(warmSlot) warm_bytes=\(bytes)")
        networks[1].queue.sync { _ = networks[1].excluded.insert(5) }
        vm.stop { error in
            guard !self.failing else { return }
            do {
                if let error { throw error }
                try require(vm.state == .stopped, "owner4 did not stop")
                try self.evidence.owner4StopConfirmed()
                try self.captures[4].closeWriter()
                self.event("HOST_OWNER4_STOP slot=5 boot=\(boot) disk=\(disk)")
                if let restart = self.restart {
                    try restart.stopped(vm)
                    self.guests[owner4Index] = nil
                    self.started.remove(owner4Index)
                } else {
                    self.recordStop(owner4Index)
                }
                try self.mark("owner4-cut")
            } catch { self.fail(error) }
        }
        DispatchQueue.main.asyncAfter(deadline: .now() + 8) {
            if !self.evidence.owner4Stopped { self.fail(Failure("owner4 force-stop deadline")) }
        }
    }

    private func attachOwner4IfReleased() throws {
        guard let restart, try restart.claim(drained: captures[owner4Index].drained) else { return }
        try require(guests[owner4Index] == nil && !started.contains(owner4Index) &&
                    !stopped.contains(owner4Index) && !evidence.readyToStop,
                    "owner4 restart overlaps original guest or phase shutdown")
        let disk = ids[owner4Index]
        try require(try diskID(disks[owner4Index]) == disk, "owner4 disk changed before restart")
        try checkLargeSpace(root, minimum: 1 << 30)
        stoppedOwner4Digest = sha(try bounded(dir.appendingPathComponent("node5.log")))
        // Only the released original VM may leave a running receipt on this disk.
        // Bind the one-time takeover to that boot before the next VM can start.
        try Data("\(evidence.boots[owner4Index])\n".utf8).write(
            to: dir.appendingPathComponent("bin/owner4-restart-boot"), options: .withoutOverwriting)
        event("HOST_OWNER4_RESTART slot=5 boot=\(evidence.boots[owner4Index]) disk=\(disk)")
        let pair = try nicPair()
        let (vm, capture) = try makeGuest(slot: owner4GuestSlot, handles: [pair.guest],
                                          logName: owner4RejoinLog, rejoin: true)
        try networks[1].replaceExcludedEndpoint(slot: owner4GuestSlot, with: pair.host)
        guests[owner4Index] = vm
        rejoinCapture = capture
        startGuest(owner4Index)
    }

    private func publishOwner4Rejoined() throws {
        guard let restart, let boot = evidence.owner4RejoinBoot else {
            throw Failure("owner4 rejoin lacks validated readiness")
        }
        try require(guests[owner4Index]?.state == .running && started.contains(owner4Index),
                    "owner4 rejoin guest is not running")
        let disk = ids[owner4Index]
        try require(try diskID(disks[owner4Index]) == disk, "owner4 disk changed during rejoin")
        try restart.publish()
        try networks[1].queue.sync {
            try require(networks[1].excluded.remove(owner4GuestSlot) != nil, "owner4 LAN was not fenced")
        }
        event("HOST_OWNER4_REJOINED slot=5 boot=\(boot) disk=\(disk)")
        try mark("owner4-rejoined")
    }

    func monitor() {
        guard !failing else { return }
        do {
            if large && DispatchTime.now() >= spaceCheck {
                try checkLargeSpace(root, minimum: 1 << 30)
                spaceCheck = .now() + 1
            }
            if stopped.count == slots && !detached {
                // Release all Virtualization attachments before closing our
                // write ends. Pipe EOF is the end-of-console barrier.
                guests.removeAll()
                for capture in captures { try capture.closeWriter() }
                try rejoinCapture?.closeWriter()
                detached = true
            }
            for capture in captures { try capture.poll() }
            let consoles = try (1...slots).map { try lines(dir.appendingPathComponent("node\($0).log"), allowPartial: true) }
            try rejoinCapture?.poll()
            if let restart, restart.deadline == nil, consoles[0].contains("DUAL_REPORT_END large-repair-degraded") {
                restart.observeDegraded()
                event("HOST_DEGRADED slot=5 boot=\(evidence.boots[owner4Index]) disk=\(ids[owner4Index])")
            }
            try restart?.checkDeadline()
            let rejoinURL = dir.appendingPathComponent(owner4RejoinLog)
            let rejoin = restart?.started == true ? try lines(rejoinURL, allowPartial: true) : nil
            let candidateAttached = recovery.map { _ in started.contains(4) }
            if let action = try evidence.next(consoles, candidateAttached: candidateAttached, rejoin: rejoin) {
                switch action {
                case .mark("owner4-rejoined"): try publishOwner4Rejoined()
                case .mark("owner4-repair-complete"):
                    guard let restart else { throw Failure("repair completion outside live-repair") }
                    try restart.finishRepair()
                    try mark("owner4-repair-complete")
                case .mark(let name): try mark(name)
                case .restartOwner4:
                    guard let restart else { throw Failure("restart outside live-repair") }
                    try restart.authorize()
                case .bootstrap(_, let bytes):
                    try bytes.write(to: dir.appendingPathComponent("bin/catalog.conf"), options: .withoutOverwriting)
                    try mark("bootstrap-ready")
                case .stopB: try forceStopB()
                case .stopOwner4(let slot, let bytes): try forceStopOwner4(warmSlot: slot, bytes: bytes)
                case .startCandidate:
                    try require(recovery != nil && guests[4]?.state == .stopped && consoles[4].isEmpty &&
                                !started.contains(4), "candidate already started")
                    try mark("candidate-start")
                    startGuest(4)
                case .replace(let pin):
                    guard let recovery else { throw Failure("replacement was not armed") }
                    try Data("\(recovery.pins[3])\n\(pin)\n".utf8)
                        .write(to: dir.appendingPathComponent("bin/recovery-pins"), options: .withoutOverwriting)
                    try mark("replace-go")
                }
            }
            try attachOwner4IfReleased()
            if let drainDeadline {
                if captures.allSatisfy(\.drained) && rejoinCapture?.drained != false {
                    try require(evidence.readyToStop && (large || phase != "fresh" || evidence.routerBStopped), "unfinished phase")
                    try require(try disks.map(diskID) == ids, "disk identity changed during run")
                    if let (original, id) = originalDisk {
                        try require(try diskID(original) == id, "retired owner image changed identity")
                    }
                    let logs = try large ? largeGuestLogs(dir, phase: phase) : guestLogs(dir, phase)
                    try require(logs.map(\.boot) == evidence.boots, "guest boot changed after EOF")
                    if large {
                        try checkLargeSpace(root, minimum: 1 << 30)
                        _ = try evidence.next(logs.map(\.rows), rejoin: rejoin)
                        try evidence.confirmLargeGuests(logs.map(\.rows), rejoin: rejoin)
                    } else {
                        try confirmGuests(logs.map(\.rows), phase: phase)
                    }
                    for (index, console) in logs.enumerated() { event(console.receipt(slot: index + 1)) }
                    if let restart {
                        try require(logs[owner4Index].digest == stoppedOwner4Digest, "original owner4 console changed after EOF")
                        guard restart.repaired, let boot = evidence.owner4RejoinBoot else {
                            throw Failure("live-repair completed without rejoin and repair")
                        }
                        let data = try bounded(rejoinURL)
                        let sealed = try PendingConsole(data)
                        try require(sealed.complete && sealed.lines == rejoin, "rejoin console changed after EOF")
                        event("HOST_REJOIN_CONSOLE slot=5 boot=\(boot) sha=\(sha(data))")
                    }
                    for (i, lan) in networks.enumerated() {
                        try lan.queue.sync {
                            event("HOST_LAN slot=\(i+1) sent=\(lan.sent) drops=\(lan.drops) retries=\(lan.retries) isolated=\(lan.isolated)")
                            try require(lan.sent > 0 && lan.drops == 0, "private LAN \(i+1) lost frames")
                        }
                    }
                    event("HOST_COMPLETE phase=\(phase)")
                    exit(0)
                }
                try require(.now() < drainDeadline, "serial drain deadline")
            }
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.08, execute: monitor)
        } catch { fail(error) }
    }
}

do {
    let args = CommandLine.arguments
    try require(args.count >= 2, "usage: host launch[-large] ROOT fresh|reopen / host launch-large ROOT disk-loss|live-loss|live-repair / host verify[-large|-disk-loss|-live-loss|-live-repair] ROOT / host self-test")
    switch args[1] {
    case "self-test" where args.count == 2:
        try selfTest()
        try selfTestLargeLaunch()
        try selfTestOwner4Restart()
    case "clone" where args.count == 4:
        let source = URL(fileURLWithPath: args[2]), target = URL(fileURLWithPath: args[3])
        _ = try diskID(source)
        guard clonefile(source.path, target.path, UInt32(CLONE_NOFOLLOW)) == 0 else {
            throw systemFailure("APFS disk clone")
        }
        _ = try diskID(target)
    case "outage" where args.count == 3:
        let dir = URL(fileURLWithPath: args[2], isDirectory: true).appendingPathComponent("fresh")
        for row in try report(guestLogs(dir, "fresh")[0].rows, "outage") { print(row) }
    case "verify" where args.count == 3:
        try verifyRun(URL(fileURLWithPath: args[2], isDirectory: true))
    case "verify-disk-loss" where args.count == 3:
        try verifyDiskLoss(URL(fileURLWithPath: args[2], isDirectory: true))
    case "verify-live-loss" where args.count == 3:
        try verifyLiveLoss(URL(fileURLWithPath: args[2], isDirectory: true))
    case "verify-live-repair" where args.count == 3:
        try verifyLiveRepair(URL(fileURLWithPath: args[2], isDirectory: true))
    case "verify-large" where args.count == 3:
        try verifyLarge(URL(fileURLWithPath: args[2], isDirectory: true))
    case let command where ["launch", "launch-large"].contains(command) &&
        args.count == 4 && (["fresh", "reopen"].contains(args[3]) ||
            (command == "launch-large" && ["disk-loss", "live-loss", "live-repair"].contains(args[3]))):
        let launcher = try Launcher(root: URL(fileURLWithPath: args[2], isDirectory: true),
                                    phase: args[3], large: command == "launch-large")
        try launcher.configure()
        launcher.run()
        dispatchMain()
    default: throw Failure("unsupported host command")
    }
} catch {
    FileHandle.standardError.write(Data("dual launcher: \(error)\n".utf8))
    exit(1)
}
